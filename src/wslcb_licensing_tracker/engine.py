"""Async database engine and connection management for PostgreSQL.

Provides an AsyncEngine with connection pooling and a get_db() async
context manager for use as a FastAPI dependency or standalone async
caller.
"""

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from . import config
from .config import DATABASE_URL_ENV, EnvFileError, env, installed_database_url, is_release

logger = logging.getLogger(__name__)


def get_database_url() -> str:
    """Return ``DATABASE_URL_ENV``; unset, a release reads the host's, and a checkout refuses.

    The live release's CLI runs from shells that don't load
    ``/etc/wslcb-licensing-tracker/.env``, so it takes the URL from there
    (#389). A checkout never does: until #319 it had production's as a default
    too, so unmerged code wrote to production.
    """
    url = env(DATABASE_URL_ENV)
    if url is not None:  # set but empty fails to connect; it never means the default
        return url
    if is_release():
        try:
            url = installed_database_url()
            parse_database_url(url)
        except EnvFileError as exc:
            msg = f"{DATABASE_URL_ENV} is not set, and {exc}; set it to the database's URL"
            raise SystemExit(msg) from None
        except ArgumentError as exc:
            msg = f"in {config.ETC_DIR / '.env'}, {exc}"
            raise SystemExit(msg) from None
        return url
    msg = (
        f"{DATABASE_URL_ENV} is not set, and a checkout has no default database: name one "
        "(production's CLI is /srv/wslcb-licensing-tracker/live/.venv/bin/wslcb)"
    )
    raise SystemExit(msg)


def parse_database_url(raw: str) -> URL:
    """Parse a database URL, or raise an ``ArgumentError`` that holds no part of it.

    SQLAlchemy's own errors can quote it, and so can the driver's: after an
    unescaped ``@``, the password's tail is read as the host, the port, the
    database or the query. So a second ``@`` is refused wherever it falls.
    """
    try:
        url = make_url(raw)
        url.get_dialect()
    except (ArgumentError, ValueError):  # ValueError: a port that isn't a number
        url = None
    if url is None or raw.count("@") > 1:
        msg = f"{DATABASE_URL_ENV} is not a database URL; an @ in the password is written %40"
        raise ArgumentError(msg)
    return url


def create_engine_from_env(
    *,
    pool_size: int = 5,
    max_overflow: int = 10,
    echo: bool = False,
) -> AsyncEngine:
    """Create an AsyncEngine from ``get_database_url()``.

    Call once at application startup; store on ``app.state.engine``.
    """
    try:
        url = parse_database_url(get_database_url())
    except ArgumentError as exc:
        logger.critical("%s", exc)
        raise
    # pool_pre_ping: a Postgres restart closes every pooled connection, and an
    # unchecked pool hands a dead one to the next request, which fails (#371).
    # It checks a connection only as it's taken: a request still fails while
    # Postgres is down, or if its connection drops midway.
    engine = create_async_engine(
        url,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_pre_ping=True,
        echo=echo,
    )
    logger.debug("created async engine")
    return engine


@asynccontextmanager
async def get_db(engine: AsyncEngine) -> AsyncGenerator[AsyncConnection, None]:
    """Yield an AsyncConnection from the pool.

    Usage as FastAPI dependency (in app.py)::

        async def get_db_dep(request: Request):
            async with get_db(request.app.state.engine) as conn:
                yield conn

        # Then use with: conn: AsyncConnection = Depends(get_db_dep)

    Usage in non-web code::

        engine = create_engine_from_env()
        async with get_db(engine) as conn:
            result = await conn.execute(select(license_records))
    """
    async with engine.connect() as conn:
        yield conn
