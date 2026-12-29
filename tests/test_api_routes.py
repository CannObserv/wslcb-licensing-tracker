"""Tests for versioned API routes (/api/v1/).

Covers envelope structure, /cities, /stats, /export, /health, and /health/ingest.
Uses FastAPI TestClient with async dependency overrides; no disk DB,
no network calls.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from wslcb_licensing_tracker.api_routes import _get_db, _ok
from wslcb_licensing_tracker.app import app
from wslcb_licensing_tracker.config import ENABLE_PUBLIC_CSV_EXPORT_ENV

from ._support import stamped_engine

# ---------------------------------------------------------------------------
# Async helpers
# ---------------------------------------------------------------------------


async def _async_empty_gen() -> AsyncGenerator[dict, None]:
    """Async generator that yields nothing (empty export cursor)."""
    return
    yield  # make it a generator


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

#: scrape_freshness() payloads (#197): last good fetch 2 h ago; the 2026-10-13
#: outage two days in; a database that has never been scraped.
_FRESH = {
    "last_success_at": datetime(2026, 10, 12, 14, 31, tzinfo=UTC),
    "last_attempt_status": "success",
    "consecutive_errors": 0,
    "stale": False,
    "stale_after_hours": 26,
}
_STALE = {
    "last_success_at": datetime(2026, 10, 12, 14, 31, tzinfo=UTC),
    "last_attempt_status": "error",
    "consecutive_errors": 4,
    "stale": True,
    "stale_after_hours": 26,
}
_NO_HISTORY = {
    "last_success_at": None,
    "last_attempt_status": None,
    "consecutive_errors": 0,
    "stale": True,
    "stale_after_hours": 26,
}


@pytest.fixture
def mock_conn():
    """AsyncMock connection with execute returning a mock result."""
    conn = AsyncMock()
    conn.execute.return_value = MagicMock()
    return conn


@pytest.fixture
def mock_engine():
    """A mock AsyncEngine that can be stored on app.state."""
    engine = MagicMock()
    engine.dispose = AsyncMock()
    return engine


@pytest.fixture
def client(mock_conn, mock_engine):
    """TestClient with _get_db dependency overridden to yield mock_conn.

    Sets app.state.engine directly so routes that access it without going
    through the dependency (health, export) work without running the lifespan.
    """

    async def _fake_get_db():
        yield mock_conn

    app.dependency_overrides[_get_db] = _fake_get_db

    @asynccontextmanager
    async def _healthy_db_ctx(engine):
        conn = AsyncMock()
        yield conn

    # Patch queries_* functions used by the routes.
    # app.get_current_user must also be patched: ADMIN_DEV_EMAIL_ENV in the environment
    # causes _lookup_admin() to be called from the 404 exception handler (_tpl)
    # via get_current_user, which hits the mock engine and produces a coroutine error.
    patches = (
        patch("wslcb_licensing_tracker.api_routes.get_cities_for_state", new_callable=AsyncMock),
        patch("wslcb_licensing_tracker.api_routes.get_stats", new_callable=AsyncMock),
        patch("wslcb_licensing_tracker.api_routes.export_records_cursor"),
        patch("wslcb_licensing_tracker.api_routes.get_db"),
        patch("wslcb_licensing_tracker.app.get_current_user", new_callable=AsyncMock),
        patch("wslcb_licensing_tracker.api_routes.scrape_freshness", new_callable=AsyncMock),
    )
    (
        mock_cities,
        mock_stats,
        mock_export,
        mock_get_db,
        mock_get_current_user,
        mock_freshness,
    ) = [p.start() for p in patches]
    mock_get_current_user.return_value = None
    mock_freshness.return_value = _FRESH

    mock_cities.return_value = ["SEATTLE", "TACOMA"]
    mock_stats.return_value = {
        "total_records": 0,
        "new_application_count": 0,
        "approved_count": 0,
        "discontinued_count": 0,
        "unique_businesses": 0,
        "unique_licenses": 0,
        "unique_entities": 0,
        "pipeline": {},
        "date_range": None,
        "last_scrape": None,
    }
    mock_export.return_value = _async_empty_gen()
    mock_get_db.side_effect = _healthy_db_ctx

    # Stamp engine on app.state directly — no lifespan needed. The helper
    # restores the prior value on exit so nothing leaks onto the shared
    # `app` singleton (#155).
    with stamped_engine(mock_engine):
        tc = TestClient(app, raise_server_exceptions=True)
        yield tc

        for p in patches:
            p.stop()
        app.dependency_overrides.pop(_get_db, None)


# ---------------------------------------------------------------------------
# Envelope helper
# ---------------------------------------------------------------------------


def _assert_envelope(body: dict, ok: bool = True):
    """Assert the standard response envelope fields are present."""
    assert "ok" in body
    assert "message" in body
    assert "data" in body
    assert isinstance(body["message"], str)
    assert body["ok"] is ok


# ---------------------------------------------------------------------------
# GET /api/v1/cities
# ---------------------------------------------------------------------------


class TestCitiesEndpoint:
    def test_valid_state_returns_envelope(self, client):
        resp = client.get("/api/v1/cities?state=WA")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body)
        assert isinstance(body["data"], list)

    def test_unknown_state_returns_empty_list(self, client):
        resp = client.get("/api/v1/cities?state=ZZ")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body)
        assert body["data"] == []

    def test_missing_state_returns_empty_list(self, client):
        resp = client.get("/api/v1/cities")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body)
        assert body["data"] == []

    def test_cache_control_header_present(self, client):
        resp = client.get("/api/v1/cities?state=WA")
        assert "cache-control" in resp.headers

    def test_data_is_encoded_like_the_stats_envelope(self, client):
        """/cities must share the encoding path /stats uses (#170).

        get_cities_for_state returns plain strings today, so the date below is
        contrived — the guard is that both endpoints build their envelope through
        the same helper, rather than /cities hand-rolling JSONResponse and
        silently reintroducing the raw json.dumps that broke /stats.
        """
        with patch(
            "wslcb_licensing_tracker.api_routes.get_cities_for_state",
            new_callable=AsyncMock,
        ) as mock_cities:
            mock_cities.return_value = [date(2026, 8, 25)]
            resp = client.get("/api/v1/cities?state=WA")

        assert resp.status_code == 200
        assert resp.json()["data"] == ["2026-08-25"]
        assert "cache-control" in resp.headers


# ---------------------------------------------------------------------------
# _ok() envelope helper
# ---------------------------------------------------------------------------


class TestOkHelper:
    def test_forwards_headers(self):
        """_ok must carry headers so header-bearing routes can share it (#170)."""
        resp = _ok([], "OK", headers={"Cache-Control": "public, max-age=300"})
        assert resp.headers["cache-control"] == "public, max-age=300"

    def test_encodes_non_native_types(self):
        resp = _ok({"when": datetime(2026, 8, 25, 13, 33, 28, tzinfo=UTC)})
        assert b"2026-08-25T13:33:28" in resp.body


# ---------------------------------------------------------------------------
# GET /api/v1/stats
# ---------------------------------------------------------------------------


class TestStatsEndpoint:
    def test_returns_envelope(self, client):
        resp = client.get("/api/v1/stats")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body)

    def test_data_contains_expected_keys(self, client):
        resp = client.get("/api/v1/stats")
        data = resp.json()["data"]
        for key in (
            "total_records",
            "new_application_count",
            "approved_count",
            "discontinued_count",
            "unique_businesses",
            "unique_licenses",
            "unique_entities",
            "pipeline",
        ):
            assert key in data, f"Missing key: {key}"

    def test_date_range_is_list_or_null(self, client):
        resp = client.get("/api/v1/stats")
        date_range = resp.json()["data"]["date_range"]
        assert date_range is None or isinstance(date_range, list)

    def test_last_scrape_datetimes_are_serialized(self, client):
        """A real scrape_log row carries tz-aware datetimes (#170).

        The envelope must render them as ISO strings instead of blowing up
        in json.dumps, which is what took /api/v1/stats to a 500 in prod.
        """
        started = datetime(2026, 8, 25, 13, 33, 28, tzinfo=UTC)
        finished = datetime(2026, 8, 25, 13, 33, 52, tzinfo=UTC)
        with patch(
            "wslcb_licensing_tracker.api_routes.get_stats", new_callable=AsyncMock
        ) as mock_stats:
            mock_stats.return_value = {
                "total_records": 1,
                "new_application_count": 1,
                "approved_count": 0,
                "discontinued_count": 0,
                "unique_businesses": 1,
                "unique_licenses": 1,
                "unique_entities": 1,
                "pipeline": {},
                "date_range": ("2026-08-01", "2026-08-25"),
                "last_scrape": {
                    "id": 7,
                    "started_at": started,
                    "finished_at": finished,
                    "created_at": started,
                    "status": "success",
                    "records_new": 191,
                },
            }
            resp = client.get("/api/v1/stats")

        assert resp.status_code == 200
        last_scrape = resp.json()["data"]["last_scrape"]
        assert last_scrape["started_at"].startswith("2026-08-25T13:33:28")
        assert last_scrape["finished_at"].startswith("2026-08-25T13:33:52")
        assert last_scrape["records_new"] == 191
        assert resp.json()["data"]["date_range"] == ["2026-08-01", "2026-08-25"]

    def test_empty_corpus_date_range_is_null(self, client):
        """An empty corpus yields (None, None) from get_stats — a truthy tuple.

        The endpoint must still report null rather than [null, null].
        """
        with patch(
            "wslcb_licensing_tracker.api_routes.get_stats", new_callable=AsyncMock
        ) as mock_stats:
            mock_stats.return_value = {
                "total_records": 0,
                "pipeline": {},
                "date_range": (None, None),
                "last_scrape": None,
            }
            resp = client.get("/api/v1/stats")

        assert resp.status_code == 200
        assert resp.json()["data"]["date_range"] is None


# ---------------------------------------------------------------------------
# GET /api/v1/export
# ---------------------------------------------------------------------------


class TestExportEndpoint:
    """The CSV itself, with export open to everyone; who may have it is TestExportAccess's."""

    @pytest.fixture(autouse=True)
    def _public(self, monkeypatch):
        monkeypatch.setenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, "true")

    def test_returns_csv_content_type(self, client):
        resp = client.get("/api/v1/export")
        assert resp.status_code == 200
        assert "text/csv" in resp.headers["content-type"]

    def test_csv_has_header_row(self, client):
        resp = client.get("/api/v1/export")
        first_line = resp.text.splitlines()[0]
        assert "section_type" in first_line
        assert "license_number" in first_line

    def test_content_disposition_header(self, client):
        resp = client.get("/api/v1/export")
        assert "attachment" in resp.headers.get("content-disposition", "")


class TestExportAccess:
    """Export is for admins, and for everyone else only while the setting is on (#377)."""

    ADMIN = {"id": 1, "email": "admin@example.org", "role": "admin"}
    SIGNED_IN = {"X-Forwarded-Proto": "https", "X-ExeDev-Email": "someone@example.org"}
    SIGNED_OUT = {"X-Forwarded-Proto": "https"}

    @pytest.fixture
    def get(self, client):
        """GET the export as one kind of caller; returns the response and the cursor's mock."""

        def _get(headers, admin=None):
            with (
                patch(
                    "wslcb_licensing_tracker.admin_auth._lookup_admin",
                    new=AsyncMock(return_value=admin),
                ),
                patch(
                    "wslcb_licensing_tracker.api_routes.export_records_cursor",
                    return_value=_async_empty_gen(),
                ) as cursor,
            ):
                return client.get("/api/v1/export", headers=headers), cursor

        return _get

    @pytest.mark.parametrize("value", [None, "", "0", "false", "nonsense"])
    def test_off_is_a_404_and_opens_no_cursor(self, get, monkeypatch, value):
        if value is not None:
            monkeypatch.setenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, value)
        resp, cursor = get(self.SIGNED_OUT)
        assert resp.status_code == 404
        assert "content-disposition" not in resp.headers
        cursor.assert_not_called()

    def test_signed_in_without_being_an_admin_is_a_404(self, get):
        resp, cursor = get(self.SIGNED_IN, admin=None)
        assert resp.status_code == 404
        cursor.assert_not_called()

    def test_an_admin_gets_the_csv_while_it_is_off(self, get):
        resp, cursor = get(self.SIGNED_IN, admin=dict(self.ADMIN))
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/csv")
        cursor.assert_called_once()

    @pytest.mark.parametrize("value", ["1", "true", "YES"])
    def test_on_gives_everyone_the_csv(self, get, monkeypatch, value):
        monkeypatch.setenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, value)
        resp, cursor = get(self.SIGNED_OUT)
        assert resp.status_code == 200
        cursor.assert_called_once()

    def test_the_api_docs_say_who_may_use_it(self, client):
        route = client.get("/openapi.json").json()["paths"]["/api/v1/export"]["get"]
        assert "admin" in route["description"].lower()
        assert "404" in route["responses"]


# ---------------------------------------------------------------------------
# GET /api/v1/health
# ---------------------------------------------------------------------------


class TestHealthEndpoint:
    def test_healthy_returns_200(self, client):
        # client fixture sets up _healthy_db_ctx as default get_db
        resp = client.get("/api/v1/health")
        assert resp.status_code == 200

    def test_healthy_envelope(self, client):
        resp = client.get("/api/v1/health")
        body = resp.json()
        _assert_envelope(body, ok=True)

    def test_healthy_data_contains_db_ok(self, client):
        resp = client.get("/api/v1/health")
        assert resp.json()["data"]["db"] == "ok"

    def test_healthy_data_contains_build(self, client):
        resp = client.get("/api/v1/health")
        assert "build" in resp.json()["data"]

    def test_db_error_returns_503(self, client):
        with patch("wslcb_licensing_tracker.api_routes.get_db") as mock_get_db:

            @asynccontextmanager
            async def _broken_get_db_ctx(engine):
                raise Exception("disk I/O error")
                yield  # unreachable — required by @asynccontextmanager

            mock_get_db.side_effect = _broken_get_db_ctx
            resp = client.get("/api/v1/health")
        assert resp.status_code == 503

    def test_db_error_envelope(self, client):
        with patch("wslcb_licensing_tracker.api_routes.get_db") as mock_get_db:

            @asynccontextmanager
            async def _broken_get_db_ctx(engine):
                raise Exception("disk I/O error")
                yield  # unreachable — required by @asynccontextmanager

            mock_get_db.side_effect = _broken_get_db_ctx
            resp = client.get("/api/v1/health")
        body = resp.json()
        _assert_envelope(body, ok=False)
        assert body["data"]["db"] == "error"
        assert "detail" in body["data"]

    def test_db_error_detail_does_not_leak_exception_text(self, client, caplog):
        """/health is public (systemd + uptime monitors), so the 503 body must not
        echo the driver error — asyncpg renders host/port/user/database into it."""
        dsn_ish = (
            "connection to server at 10.0.0.7 port 5432 failed: "
            "password authentication failed for user 'wslcb'"
        )

        with patch("wslcb_licensing_tracker.api_routes.get_db") as mock_get_db:

            @asynccontextmanager
            async def _broken_get_db_ctx(engine):
                raise Exception(dsn_ish)
                yield  # unreachable — required by @asynccontextmanager

            mock_get_db.side_effect = _broken_get_db_ctx
            with caplog.at_level("WARNING"):
                resp = client.get("/api/v1/health")

        assert resp.status_code == 503
        assert dsn_ish not in resp.text
        assert "10.0.0.7" not in resp.text
        assert resp.json()["data"]["detail"] == "database unreachable"
        assert dsn_ish in caplog.text  # operators still get the real cause

    def test_no_auth_required(self):
        """Health endpoint must respond without any auth headers."""
        # Invariant under test: /health needs no credentials (rules out 401/403).
        # A bare TestClient never drives the lifespan, and get_db is patched to
        # raise, so no real PG connection is attempted — the route catches the
        # failure and always returns 503. We assert 503 exactly: a 401/403 would
        # mean auth crept onto the endpoint, and a 200 would mean the patch
        # stopped taking effect (the real DB got hit).
        with patch("wslcb_licensing_tracker.api_routes.get_db") as mock_get_db:

            @asynccontextmanager
            async def _fail_ctx(engine):
                raise Exception("no real DB in test")
                yield  # unreachable — required by @asynccontextmanager

            mock_get_db.side_effect = _fail_ctx
            plain_client = TestClient(app)
            resp = plain_client.get("/api/v1/health")
        assert resp.status_code == 503


class TestHealthScrapeFreshness:
    """/health reports scrape freshness but answers 200 regardless (#197).

    wslcb-licensing-tracker-healthcheck restarts the web app on any non-2xx; a restart can't
    fix an upstream outage, so staleness must never fail liveness.
    """

    @pytest.mark.parametrize(
        ("freshness", "message"),
        [
            (_FRESH, "Healthy"),
            (_STALE, "Healthy; scrape stale"),
            (_NO_HISTORY, "Healthy; scrape stale"),
        ],
    )
    def test_200_with_scrape_object(self, client, freshness, message):
        with patch(
            "wslcb_licensing_tracker.api_routes.scrape_freshness",
            new_callable=AsyncMock,
            return_value=freshness,
        ):
            resp = client.get("/api/v1/health")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body, ok=True)
        assert body["message"] == message
        assert body["data"]["db"] == "ok"
        scrape = body["data"]["scrape"]
        assert scrape["stale"] is freshness["stale"]
        assert scrape["consecutive_errors"] == freshness["consecutive_errors"]
        assert scrape["last_attempt_status"] == freshness["last_attempt_status"]

    def test_last_success_at_is_iso_8601(self, client):
        resp = client.get("/api/v1/health")
        assert resp.json()["data"]["scrape"]["last_success_at"] == "2026-10-12T14:31:00+00:00"

    def test_freshness_failure_is_not_a_liveness_failure(self, client, caplog):
        """The DB answered SELECT 1; a scrape_log read failing is a degraded
        report, not a dead process."""
        with patch(
            "wslcb_licensing_tracker.api_routes.scrape_freshness",
            new_callable=AsyncMock,
            side_effect=Exception("relation scrape_log does not exist"),
        ):
            with caplog.at_level("WARNING"):
                resp = client.get("/api/v1/health")
        assert resp.status_code == 200
        assert resp.json()["data"]["scrape"] is None
        assert resp.json()["message"] == "Healthy; scrape freshness unknown"
        assert "scrape_log does not exist" not in resp.text
        assert "scrape_log does not exist" in caplog.text

    def test_healthcheck_unit_polls_liveness_not_ingest(self):
        """The restart-on-failure timer must not watch the freshness check."""
        unit = (
            Path(__file__).resolve().parent.parent
            / "infra"
            / "wslcb-licensing-tracker-healthcheck.service"
        )
        (exec_start,) = [
            line for line in unit.read_text().splitlines() if line.startswith("ExecStart=")
        ]
        assert "http://localhost:8000/api/v1/health ||" in exec_start
        assert "/health/ingest" not in exec_start


class TestHealthIngestEndpoint:
    """/health/ingest: 503 when the data is stale, for external uptime checks (#197)."""

    def test_fresh_returns_200(self, client):
        resp = client.get("/api/v1/health/ingest")
        assert resp.status_code == 200
        body = resp.json()
        _assert_envelope(body, ok=True)
        assert body["data"]["stale"] is False

    @pytest.mark.parametrize("freshness", [_STALE, _NO_HISTORY])
    def test_stale_returns_503(self, client, freshness):
        with patch(
            "wslcb_licensing_tracker.api_routes.scrape_freshness",
            new_callable=AsyncMock,
            return_value=freshness,
        ):
            resp = client.get("/api/v1/health/ingest")
        assert resp.status_code == 503
        body = resp.json()
        _assert_envelope(body, ok=False)
        assert body["message"] == "Scrape stale"
        assert body["data"]["consecutive_errors"] == freshness["consecutive_errors"]

    def test_unreadable_freshness_is_not_reported_as_db_down(self, client, caplog):
        """The DB answered; only scrape_log failed. Point triage at the right part."""
        with patch(
            "wslcb_licensing_tracker.api_routes.scrape_freshness",
            new_callable=AsyncMock,
            side_effect=Exception("permission denied for table scrape_log"),
        ):
            with caplog.at_level("WARNING"):
                resp = client.get("/api/v1/health/ingest")
        assert resp.status_code == 503
        body = resp.json()
        _assert_envelope(body, ok=False)
        assert body["message"] == "Scrape freshness unavailable"
        assert body["data"] == {"db": "ok", "detail": "scrape freshness unavailable"}
        assert "permission denied" not in resp.text
        assert "permission denied" in caplog.text

    def test_db_error_returns_503_without_leaking(self, client):
        dsn_ish = "connection to server at 10.0.0.7 port 5432 failed"
        with patch("wslcb_licensing_tracker.api_routes.get_db") as mock_get_db:

            @asynccontextmanager
            async def _broken_get_db_ctx(engine):
                raise Exception(dsn_ish)
                yield  # unreachable — required by @asynccontextmanager

            mock_get_db.side_effect = _broken_get_db_ctx
            resp = client.get("/api/v1/health/ingest")
        assert resp.status_code == 503
        assert "10.0.0.7" not in resp.text
        assert resp.json()["data"] == {"db": "error", "detail": "database unreachable"}


# ---------------------------------------------------------------------------
# Old paths removed
# ---------------------------------------------------------------------------


class TestOldPathsRemoved:
    """The unversioned /api/* and /export paths must no longer exist."""

    def test_api_cities_gone(self, client):
        resp = client.get("/api/cities?state=WA")
        assert resp.status_code == 404

    def test_api_stats_gone(self, client):
        resp = client.get("/api/stats")
        assert resp.status_code == 404

    def test_export_gone(self, client):
        resp = client.get("/export")
        assert resp.status_code == 404
