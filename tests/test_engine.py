"""Tests for async database engine and connection management.

Unset, a deploy release reads the URL from the host's env file (#389), and a
checkout refuses (#319). Those tests replace ``create_async_engine``, so they
cannot reach a database whatever the code under test does. The env file is a
temporary one: the suite never opens the real one (``conftest._no_host_env_file``).

Requires ``config.TEST_DATABASE_URL_ENV`` pointing at a running PostgreSQL instance.
Tests are skipped automatically when the env var is absent.
"""

import logging
import os
import re
import traceback

import pytest
from click.testing import CliRunner
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection

from wslcb_licensing_tracker import config, engine
from wslcb_licensing_tracker.app import app, lifespan
from wslcb_licensing_tracker.cli import main
from wslcb_licensing_tracker.config import (
    ADDRESS_VALIDATOR_API_KEY_ENV,
    DATABASE_URL_ENV,
    user_agent,
)
from wslcb_licensing_tracker.engine import (
    create_engine_from_env,
    get_database_url,
    get_db,
    parse_database_url,
)

PROD = "postgresql+asyncpg://wslcb:fr0m-the-file@localhost/wslcb"


@pytest.fixture
def clean(monkeypatch):
    monkeypatch.delenv(DATABASE_URL_ENV, raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    return monkeypatch


class EngineRequestedError(Exception):
    """Raised in place of building an engine; its message is the URL asked for."""


@pytest.fixture
def no_engine(clean):
    """No test using this can connect: building an engine raises instead."""

    def refuse(url, **_kwargs):
        raise EngineRequestedError(url.render_as_string(hide_password=False))

    clean.setattr(engine, "create_async_engine", refuse)
    return clean


@pytest.fixture
def checkout(no_engine, tmp_path):
    """The code runs from a tree without a ``REVISION``, with the URL unset."""
    no_engine.setattr(config, "CODE_ROOT", tmp_path)
    return tmp_path


@pytest.fixture
def release(checkout, monkeypatch):
    """The code runs from a deploy release whose host names ``PROD``, with the URL unset."""
    (checkout / "REVISION").write_text("0123456789ab\n")
    etc = checkout / "etc"
    etc.mkdir()
    (etc / ".env").write_text(
        f"# production\n{ADDRESS_VALIDATOR_API_KEY_ENV}=a-service-key\n{DATABASE_URL_ENV}={PROD}\n"
    )
    monkeypatch.setattr(config, "ETC_DIR", etc)
    return checkout


def test_unset_in_a_checkout_refuses_in_one_line(checkout):
    with pytest.raises(SystemExit) as refusal:
        get_database_url()
    message = refusal.value.code
    assert DATABASE_URL_ENV in message
    assert "\n" not in message


def test_unset_in_a_release_is_the_hosts_env_file(release):
    """Production's CLI runs from shells that don't load ``/etc/…/.env`` (#389)."""
    assert get_database_url() == PROD


def test_a_release_takes_only_the_url_from_the_file(release):
    """Its keys and check-in settings would have a by-hand command call out (#389)."""
    before = dict(os.environ)
    get_database_url()
    assert dict(os.environ) == before


def test_the_environment_wins_over_the_file(release, monkeypatch):
    monkeypatch.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://user:pw@host/db")
    assert get_database_url() == "postgresql+asyncpg://user:pw@host/db"


@pytest.mark.parametrize("value", ["", "postgresql+asyncpg://user:pw@host/db"])
def test_a_set_variable_never_opens_the_file(release, monkeypatch, value):
    """The units run as users that can't read it (#317); empty still fails to connect."""
    (release / "etc" / ".env").unlink()
    monkeypatch.setenv(DATABASE_URL_ENV, value)
    assert get_database_url() == value


def _break(env_file, how):
    if how == "missing":
        env_file.unlink()
    elif how == "unreadable":  # a directory: root, as CI may be, reads any file
        env_file.unlink()
        env_file.mkdir()
    elif how == "not text":
        env_file.write_bytes(f"{DATABASE_URL_ENV}={PROD}".encode() + b"\xff\n")
    elif how == "no URL":
        env_file.write_text(f"{ADDRESS_VALIDATOR_API_KEY_ENV}=a-service-key\n")
    elif how == "bad URL":
        env_file.write_text(f"{DATABASE_URL_ENV}={PROD.replace(':fr0m', ':p@ss:fr0m')}\n")
    else:
        env_file.write_text(f"{DATABASE_URL_ENV}=\n")


@pytest.mark.parametrize(
    "how", ["missing", "unreadable", "not text", "no URL", "empty URL", "bad URL"]
)
def test_a_release_without_a_url_refuses_in_one_line(release, how):
    env_file = release / "etc" / ".env"
    _break(env_file, how)
    result = CliRunner().invoke(main, ["db", "check"])
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert result.exit_code == 1
    message = result.output.strip()
    assert "\n" not in message
    assert DATABASE_URL_ENV in message
    assert str(env_file) in message
    assert "a-service-key" not in message
    assert "fr0m-the-file" not in message


def test_the_cli_refuses_from_a_checkout(checkout):
    result = CliRunner().invoke(main, ["db", "check"])
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert result.exit_code == 1
    assert DATABASE_URL_ENV in result.output


def test_the_cli_reads_the_file_in_a_release(release):
    result = CliRunner().invoke(main, ["db", "check"])
    assert isinstance(result.exception, EngineRequestedError), repr(result.exception)
    assert str(result.exception) == PROD


@pytest.mark.asyncio
async def test_the_web_refuses_from_a_checkout(checkout):
    with pytest.raises(SystemExit, match=DATABASE_URL_ENV):
        async with lifespan(app):
            pass


@pytest.mark.asyncio
async def test_the_web_reads_the_file_in_a_release(release):
    with pytest.raises(EngineRequestedError) as requested:
        async with lifespan(app):
            pass
    assert str(requested.value) == PROD


def test_a_command_without_a_database_runs_unset(checkout):
    result = CliRunner().invoke(main, ["ops", "user-agent"])
    assert result.exit_code == 0, result.output
    assert result.stdout == user_agent() + "\n"


def test_the_sample_env_never_names_production():
    """A copied ``.env.example`` must not put a checkout back on production (#319)."""
    sample = (config.CODE_ROOT / ".env.example").read_text(encoding="utf-8")
    values = [
        line.partition("=")[2]
        for line in sample.splitlines()
        if line.lstrip("# ").startswith(f"{DATABASE_URL_ENV}=")
    ]
    assert len(values) == 1
    assert make_url(values[0]).database != make_url(PROD).database


def test_no_database_password_is_written_in_the_code():
    """A default URL in the code outlived its password by a day (#389)."""
    source = config.CODE_ROOT / "src"
    hits = [
        f"{path.relative_to(source)}:{n}"
        for path in sorted(source.rglob("*.py"))
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if re.search(r"postgres\w*(\+\w+)?://[^\s:/@]+:[^\s@{]+@", line)
    ]
    assert hits == []


def test_get_database_url_from_env(clean):
    clean.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://user:pw@host/db")
    assert get_database_url() == "postgresql+asyncpg://user:pw@host/db"


def test_get_database_url_ignores_a_leftover_legacy_name(clean):
    """No-prod guard (#204): a stray old ``DATABASE_URL`` can't override the new name."""
    clean.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://user:pw@host/db_test")
    clean.setenv("DATABASE_URL", PROD)
    assert get_database_url().endswith("/db_test")


def test_get_database_url_legacy_only_is_unset(checkout, monkeypatch):
    """#244: the pre-#204 ``DATABASE_URL`` alone is no longer read."""
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://user:pw@host/legacy")
    with pytest.raises(SystemExit, match=DATABASE_URL_ENV):
        get_database_url()


def test_get_database_url_set_but_empty_is_not_the_default(clean):
    """No-prod guard (#204): an empty value must not become the prod default."""
    clean.setenv(DATABASE_URL_ENV, "")
    assert get_database_url() == ""


def test_engine_logs_never_carry_the_password(clean, caplog):
    clean.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://u:s3cret@host/db")
    with caplog.at_level(logging.DEBUG, logger="wslcb_licensing_tracker.engine"):
        create_engine_from_env()
    clean.setenv(DATABASE_URL_ENV, "not a url s3cret")
    with (
        caplog.at_level(logging.DEBUG, logger="wslcb_licensing_tracker.engine"),
        pytest.raises(ArgumentError),
    ):
        create_engine_from_env()
    assert caplog.records
    for part in ("s3cret", "host", "u:"):
        assert part not in caplog.text


BROKEN_URLS = [
    "not a url s3cret",
    "postgresql+asyncpg://u:p@ss:s3cret@localhost/db",  # the tail is the port
    "postgresql+asyncpg://u:p@s3cret@localhost/db",  # the host
    "postgresql+asyncpg://u:p@ss/s3cret@localhost/db",  # the database
    "postgresql+asyncpg://u:p@ss?s3cret=x@localhost/db",  # the query
    "postgresql+asyncpg://u:p@ss?s3cret@localhost/db",  # nowhere: SQLAlchemy drops it
    "s3cret://u:p@localhost/db",  # the driver
]


@pytest.mark.parametrize("url", BROKEN_URLS)
def test_a_url_that_doesnt_parse_is_never_printed(clean, caplog, url):
    """By hand, a traceback would print it in the operator's terminal (#389)."""
    clean.setenv(DATABASE_URL_ENV, url)
    with pytest.raises(ArgumentError, match=DATABASE_URL_ENV) as caught:
        create_engine_from_env()
    printed = "".join(traceback.format_exception(caught.value))
    assert "s3cret" not in printed + caplog.text


def test_parse_database_url_keeps_a_good_one():
    url = parse_database_url("postgresql+asyncpg://u:p%40ss@localhost:5433/db")
    assert (url.password, url.host, url.port, url.database) == ("p@ss", "localhost", 5433, "db")


def test_pg_engine_targets_the_test_database(pg_engine, pg_url):
    """No-prod guard (#204): the session engine is the test DB, never prod's."""
    assert pg_engine.url.database == make_url(pg_url).database
    assert pg_engine.url.database != make_url(PROD).database


@pytest.mark.asyncio(loop_scope="session")
async def test_engine_connects(pg_engine):
    """Engine can open a connection and run a query."""
    async with pg_engine.connect() as conn:
        result = await conn.execute(text("SELECT 1 AS val"))
        row = result.mappings().one()
        assert row["val"] == 1


@pytest.mark.asyncio(loop_scope="session")
async def test_a_connection_the_server_closed_is_replaced(pg_engine, pg_url, clean):
    """A Postgres restart closes every pooled connection. Ending the backend fails
    the next query the same way, without one (#371)."""
    clean.setenv(DATABASE_URL_ENV, pg_url)
    own = create_engine_from_env(pool_size=1, max_overflow=0)
    pid = text("SELECT pg_backend_pid()")
    try:
        async with own.connect() as conn:
            pooled = await conn.scalar(pid)
        async with pg_engine.connect() as conn:
            # Waits up to 5 s for the backend to be gone.
            ended = await conn.scalar(
                text("SELECT pg_terminate_backend(:pid, 5000)"), {"pid": pooled}
            )
        assert ended
        async with own.connect() as conn:
            assert await conn.scalar(pid) != pooled
    finally:
        await own.dispose()


@pytest.mark.asyncio(loop_scope="session")
async def test_get_db_yields_async_connection(pg_engine, monkeypatch):
    """get_db() yields an AsyncConnection."""
    async with get_db(pg_engine) as conn:
        assert isinstance(conn, AsyncConnection)
        result = await conn.execute(text("SELECT 42 AS answer"))
        row = result.mappings().one()
        assert row["answer"] == 42


@pytest.mark.asyncio(loop_scope="session")
async def test_alembic_baseline_creates_all_tables(pg_engine):
    """After running all migrations, all 27 app tables + alembic_version exist."""
    # Migrations already applied by pg_engine fixture — just verify the tables exist
    async with pg_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"
            )
        )
        table_names = {row[0] for row in result}

    count = len(table_names)
    # 27 app tables + 1 alembic_version
    assert count == 28

    EXPECTED_TABLES = {
        "locations",
        "license_endorsements",
        "endorsement_codes",
        "scrape_log",
        "source_types",
        "sources",
        "license_records",
        "record_endorsements",
        "entities",
        "record_entities",
        "record_links",
        "record_enrichments",
        "record_sources",
        "admin_users",
        "admin_audit_log",
        "endorsement_aliases",
        "endorsement_dismissed_suggestions",
        "regulated_substances",
        "regulated_substance_endorsements",
        "data_migrations",
        "entity_classifications",
        "entity_review_flags",
        "classification_runs",
        "entity_aliases",
        "entity_alias_dismissals",
        "entity_splits",
        "entity_split_members",
        "alembic_version",
    }
    assert table_names == EXPECTED_TABLES
