"""Alembic migration environment — async SQLAlchemy + asyncpg."""

import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from wslcb_licensing_tracker.config import DATABASE_URL_ENV, env
from wslcb_licensing_tracker.engine import parse_database_url
from wslcb_licensing_tracker.models import metadata

config = context.config
if config.config_file_name is not None:
    # disable_existing_loggers=False so an in-process `alembic upgrade` (e.g. the
    # pg_engine test fixture) does not silently disable already-imported
    # application loggers under the wslcb_licensing_tracker.* namespace.
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = metadata


def get_url() -> str:
    """The URL to migrate: ``DATABASE_URL_ENV``, and nothing else.

    Unset, refuse: there is no default database (#297). Until then the ini's
    URL, prod's ``wslcb``, was the fallback, and a bare ``uv run alembic`` from
    any checkout migrated prod (``tests/test_alembic_env.py``, #204, #244).
    """
    url = env(DATABASE_URL_ENV)
    if url is None:  # set but empty doesn't parse; it never means a default
        msg = (
            f"alembic: {DATABASE_URL_ENV} is not set; name the database to migrate "
            "(prod's is in /etc/wslcb-licensing-tracker/.env)"
        )
        raise SystemExit(msg)
    return url


def _sync_url(url: str) -> str:
    """Strip +asyncpg suffix for offline SQL generation mode.

    Parsed first: Alembic's own error for a URL it can't read quotes it (#389).
    """
    parsed = parse_database_url(url)
    return parsed.set(drivername=parsed.get_backend_name()).render_as_string(hide_password=False)


def run_migrations_offline() -> None:
    """Run migrations without a live DB connection (generates SQL)."""
    context.configure(
        url=_sync_url(get_url()),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection) -> None:  # noqa: ANN001  # connection: sqlalchemy.engine.Connection passed via run_sync callback
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    engine = create_async_engine(parse_database_url(get_url()))
    async with engine.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await engine.dispose()


def run_migrations_online() -> None:
    """Run migrations against a live database connection.

    When ``config.attributes["connection"]`` is set (e.g., from a
    ``conn.run_sync()`` callback), use it directly.  Otherwise, create a new
    async engine from the configured URL.
    """
    connection = config.attributes.get("connection")
    if connection is not None:
        do_run_migrations(connection)
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(run_async_migrations())
    else:
        loop.run_until_complete(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
