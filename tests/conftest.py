"""Shared pytest fixtures for the WSLCB licensing tracker test suite.

Provides sample record dicts representing the main record variants, and
path helpers for HTML fixtures.  All fixtures are designed for speed —
no network calls, no disk I/O for the database.

PostgreSQL tests use the pg_engine / pg_conn fixtures defined below,
which require ``config.TEST_DATABASE_URL_ENV`` to be set in the environment.
"""

import os
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from wslcb_licensing_tracker import config
from wslcb_licensing_tracker.config import (
    DATABASE_URL_ENV,
    REQUIRE_PG_TESTS_ENV,
    TEST_DATABASE_URL_ENV,
)

# CI's runner skip pin, `--expect-skips FILE` (#287): hooks pytest collects from
# this namespace.
from ._skip_pin import (  # noqa: F401
    pytest_addoption,
    pytest_collectreport,
    pytest_configure,
    pytest_runtest_logreport,
    pytest_sessionfinish,
)

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


# Tables wiped at the start of each PostgreSQL test session, in FK-safe order.
# Keeps committed data from one run from poisoning the next.
# Omissions are intentional:
#   source_types   — reference data seeded by migration 0001; reseeded explicitly below
#   data_migrations — tracks which one-time data migrations have run; must not be cleared
_PG_SESSION_TABLES = [
    "entity_split_members",
    "entity_splits",
    "entity_aliases",
    "entity_alias_dismissals",
    "classification_runs",
    "entity_review_flags",
    "entity_classifications",
    "record_links",
    "record_enrichments",
    "record_sources",
    "record_endorsements",
    "record_entities",
    "scrape_log",
    "sources",
    "license_records",
    "locations",
    "admin_users",
    "admin_audit_log",
]


# ── Production's settings ────────────────────────────────────────────


@pytest.fixture(autouse=True)
def _no_host_env_file(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every test off the host's ``/etc/wslcb-licensing-tracker`` (#389).

    ``exedev`` can read its ``.env`` here, so a test that only fakes a release
    would get production's database. One that needs the file writes its own.
    """
    monkeypatch.setattr(config, "ETC_DIR", Path("/nonexistent/wslcb-licensing-tracker"))


# ── CI enforcement ───────────────────────────────────────────────────


def pytest_sessionstart(session: pytest.Session) -> None:
    """Abort the session immediately if PG tests are required but have no database.

    Catches all PG test skip paths (fixture-based, @pytest.mark.skipif, standalone
    connection fixtures) before any collection or test execution occurs.
    """
    if os.environ.get(REQUIRE_PG_TESTS_ENV) and not os.environ.get(TEST_DATABASE_URL_ENV):
        pytest.exit(
            f"{TEST_DATABASE_URL_ENV} is not set but {REQUIRE_PG_TESTS_ENV}=1 — "
            "PostgreSQL integration tests are required in this environment",
            returncode=1,
        )


# ── Sample record dicts ──────────────────────────────────────────────
# These mirror the dict shape produced by parser.parse_records_from_table.


@pytest.fixture(autouse=True)
def _contact_email(monkeypatch):
    """Every test has a valid contact email for the outbound User-Agent (#243).

    The strict clients refuse to send without one. Tests of the missing or
    malformed case delete or override it themselves.
    """
    from wslcb_licensing_tracker.config import CONTACT_EMAIL_ENV

    monkeypatch.setenv(CONTACT_EMAIL_ENV, "tests@example.org")


@pytest.fixture(autouse=True)
def _no_configured_checkin(monkeypatch):
    """No test finds a co-status check-in configured (#196).

    The scrape command checks in from ``os.environ``. Under a unit's
    environment (a credentials directory, a monitor id) a test running it
    would POST to co-status for real. Tests that exercise a configured
    check-in build their own environ and pass it in.
    """
    from wslcb_licensing_tracker.checkin import (
        BACKUP,
        CLASSIFY,
        CREDENTIALS_DIRECTORY_ENV,
        SCRAPE,
    )

    monkeypatch.delenv(CREDENTIALS_DIRECTORY_ENV, raising=False)
    for monitor in (BACKUP, SCRAPE, CLASSIFY):
        monkeypatch.delenv(monitor.base_url_env, raising=False)
        monkeypatch.delenv(monitor.monitor_id_env, raising=False)


@pytest.fixture(autouse=True)
def _no_live_jev(monkeypatch):
    """No test finds Jev enabled or a TypeSafe key in its environment (#207).

    The post-scrape and post-import hooks call Jev when the flag is on; a
    developer shell with it set would make real, paid calls. Tests that need
    it on set it themselves.
    """
    from wslcb_licensing_tracker.config import ENV_PREFIX

    for name in ("ENABLE_JEV_CLASSIFICATION", "TYPESAFE_API_KEY"):
        monkeypatch.delenv(f"{ENV_PREFIX}{name}", raising=False)


@pytest.fixture(autouse=True)
def _default_csv_export(monkeypatch):
    """Tests see the default, public export off (#377); those that need it on set it."""
    from wslcb_licensing_tracker.config import ENABLE_PUBLIC_CSV_EXPORT_ENV

    monkeypatch.delenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, raising=False)


@pytest.fixture
def standard_new_application():
    """A plain NEW APPLICATION record (new_application section)."""
    return {
        "section_type": "new_application",
        "record_date": "2025-06-15",
        "business_name": "ACME CANNABIS CO",
        "business_location": "123 MAIN ST, SEATTLE, WA 98101",
        "applicants": "ACME CANNABIS CO; JOHN DOE; JANE SMITH",
        "license_type": "CANNABIS RETAILER",
        "application_type": "NEW APPLICATION",
        "license_number": "TST001",
        "contact_phone": "(206) 555-0100",
        "city": "SEATTLE",
        "state": "WA",
        "zip_code": "98101",
        "previous_business_name": "",
        "previous_applicants": "",
        "previous_business_location": "",
        "previous_city": "",
        "previous_state": "",
        "previous_zip_code": "",
        "scraped_at": datetime(2025, 6, 15, 12, 0, 0, tzinfo=UTC),
    }


@pytest.fixture
def assumption_record():
    """An ASSUMPTION record with buyer/seller fields."""
    return {
        "section_type": "new_application",
        "record_date": "2025-06-10",
        "business_name": "NEW LEAF DISPENSARY",
        "business_location": "789 PINE ST, TACOMA, WA 98402",
        "applicants": "NEW LEAF DISPENSARY; CAROL NEWBY",
        "license_type": "CANNABIS RETAILER",
        "application_type": "ASSUMPTION",
        "license_number": "415678",
        "contact_phone": "(253) 555-0300",
        "city": "TACOMA",
        "state": "WA",
        "zip_code": "98402",
        "previous_business_name": "OLD SMOKE SHOP",
        "previous_applicants": "OLD SMOKE SHOP; ALICE OLDEN",
        "previous_business_location": "",
        "previous_city": "",
        "previous_state": "",
        "previous_zip_code": "",
        "scraped_at": datetime(2025, 6, 10, 12, 0, 0, tzinfo=UTC),
    }


@pytest.fixture
def change_of_location_record():
    """A CHANGE OF LOCATION record with previous/new addresses."""
    return {
        "section_type": "new_application",
        "record_date": "2025-06-12",
        "business_name": "MOVING SPIRITS LLC",
        "business_location": "200 NEW BLVD, OLYMPIA, WA 98502",
        "applicants": "MOVING SPIRITS LLC; DAN MOVER",
        "license_type": "SPIRITS RETAILER",
        "application_type": "CHANGE OF LOCATION",
        "license_number": "080123",
        "contact_phone": "(360) 555-0400",
        "city": "OLYMPIA",
        "state": "WA",
        "zip_code": "98502",
        "previous_business_name": "",
        "previous_applicants": "",
        "previous_business_location": "100 OLD RD, OLYMPIA, WA 98501",
        "previous_city": "OLYMPIA",
        "previous_state": "WA",
        "previous_zip_code": "98501",
        "scraped_at": datetime(2025, 6, 12, 12, 0, 0, tzinfo=UTC),
    }


@pytest.fixture
def approved_numeric_code():
    """An approved-section record with a bare numeric license type code."""
    return {
        "section_type": "approved",
        "record_date": "2025-06-11",
        "business_name": "GREEN GARDENS LLC",
        "business_location": "500 GARDEN WAY, BELLINGHAM, WA 98225",
        "applicants": "",
        "license_type": "349,",
        "application_type": "NEW APPLICATION",
        "license_number": "420001",
        "contact_phone": "(360) 555-0500",
        "city": "BELLINGHAM",
        "state": "WA",
        "zip_code": "98225",
        "previous_business_name": "",
        "previous_applicants": "",
        "previous_business_location": "",
        "previous_city": "",
        "previous_state": "",
        "previous_zip_code": "",
        "scraped_at": datetime(2025, 6, 11, 12, 0, 0, tzinfo=UTC),
    }


@pytest.fixture
def discontinued_code_name():
    """A discontinued-section record with CODE, NAME license type format."""
    return {
        "section_type": "discontinued",
        "record_date": "2025-06-09",
        "business_name": "CLOSED SHOP INC.",
        "business_location": "999 END RD, VANCOUVER, WA 98660",
        "applicants": "",
        "license_type": "450, GROCERY STORE - BEER/WINE",
        "application_type": "DISCONTINUED",
        "license_number": "300100",
        "contact_phone": "(360) 555-0600",
        "city": "VANCOUVER",
        "state": "WA",
        "zip_code": "98660",
        "previous_business_name": "",
        "previous_applicants": "",
        "previous_business_location": "",
        "previous_city": "",
        "previous_state": "",
        "previous_zip_code": "",
        "scraped_at": datetime(2025, 6, 9, 12, 0, 0, tzinfo=UTC),
    }


@pytest.fixture(scope="session")
def pg_url() -> str | None:
    """PostgreSQL connection URL from ``TEST_DATABASE_URL_ENV``."""
    return os.environ.get(TEST_DATABASE_URL_ENV)


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def pg_engine(pg_url) -> AsyncGenerator[AsyncEngine, None]:
    """Session-scoped async engine with Alembic migrations applied.

    Skips PG tests when ``TEST_DATABASE_URL_ENV`` is not set. In CI, set
    ``REQUIRE_PG_TESTS_ENV=1`` to turn that into a hard failure (enforced by
    pytest_sessionstart before this fixture runs).

    The engine reads ``DATABASE_URL_ENV``, so that is the name set here. The
    engine's URL is checked before anything runs, so the truncation below
    can never reach a non-test database (#204).
    """
    if not pg_url:
        pytest.skip(f"{TEST_DATABASE_URL_ENV} not set — skipping PostgreSQL tests")

    from wslcb_licensing_tracker.engine import create_engine_from_env
    from wslcb_licensing_tracker.schema import init_db

    original = os.environ.get(DATABASE_URL_ENV)
    os.environ[DATABASE_URL_ENV] = pg_url
    engine = create_engine_from_env()
    if engine.url.render_as_string(hide_password=False) != make_url(pg_url).render_as_string(
        hide_password=False
    ):
        await engine.dispose()
        pytest.exit(
            "pg_engine: the engine is not the test database — refusing to truncate", returncode=1
        )

    try:
        await init_db(engine)

        # Truncate all test-writable tables for a clean slate each session.
        # Prevents stale committed data from previous runs causing false failures.
        async with engine.connect() as conn:
            for table in _PG_SESSION_TABLES:
                await conn.execute(text(f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE"))
            # Reseed source_types reference data from the canonical rows — the
            # migration INSERT has no ON CONFLICT guard, so if the table was
            # previously wiped it won't be repopulated by alembic upgrade
            # (which skips already-applied migrations). Upsert (not DO NOTHING)
            # so rows drifted by earlier eras of the test DB converge to canon.
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            from wslcb_licensing_tracker.db import SOURCE_TYPE_ROWS
            from wslcb_licensing_tracker.models import source_types

            upsert = pg_insert(source_types).values(SOURCE_TYPE_ROWS)
            await conn.execute(
                upsert.on_conflict_do_update(
                    index_elements=["id"],
                    set_={
                        "slug": upsert.excluded.slug,
                        "label": upsert.excluded.label,
                        "description": upsert.excluded.description,
                    },
                )
            )
            await conn.commit()

        yield engine
    finally:
        if original is None:
            os.environ.pop(DATABASE_URL_ENV, None)
        else:
            os.environ[DATABASE_URL_ENV] = original
        await engine.dispose()


@pytest_asyncio.fixture(loop_scope="session")
async def pg_conn(pg_engine: AsyncEngine) -> AsyncGenerator[AsyncConnection, None]:
    """AsyncConnection in a rolled-back transaction for test isolation.

    Each test gets a clean transaction that is rolled back after the test,
    so tests never see each other's data. Suitable for helpers and
    insert_record tests that don't commit internally.

    For ingest_batch (which commits), use pg_engine directly.
    """
    async with pg_engine.connect() as conn:
        trans = await conn.begin()
        yield conn
        await trans.rollback()
