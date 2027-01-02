"""The database's Alembic revision against this code's head (#297 decision 9).

``python -m wslcb_licensing_tracker.schema_state [--expect-database NAME]``,
run by the deploy's migrate hook (``scripts/deploy_hooks.sh``) from a release,
with ``DATABASE_URL_ENV`` in its environment, never its argv.

Exit codes: 0 current or ahead, 3 behind or unmigrated, 2 anything else. Never
1, which Python uses for an uncaught exception. The hook upgrades on 3 and
skips on ahead, since an expand-only schema serves older code. Ported from
init-project-fastapi's ``schema-state.py`` (archiver#330).
"""

import argparse
import asyncio
import enum
import sys
from pathlib import Path

from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from .config import CODE_ROOT, DATABASE_URL_ENV, env
from .engine import parse_database_url

#: The release (or checkout) root, whose ``alembic/`` holds the revisions.
ROOT: Path = CODE_ROOT
#: A Postgres that hangs rather than refuses would stall the deploy for 60 s.
CONNECT_TIMEOUT_SECONDS = 10
EXIT_OK, EXIT_ERROR, EXIT_BEHIND = 0, 2, 3


class SchemaState(enum.Enum):
    """Where a database stands against the code's head."""

    CURRENT = "current"
    BEHIND = "behind"
    AHEAD = "ahead"
    UNMIGRATED = "unmigrated"

    @property
    def can_serve(self) -> bool:
        """``ahead`` serves too: by the expand-only rule, older code runs on a newer schema."""
        return self in (SchemaState.CURRENT, SchemaState.AHEAD)


def code_head(script: ScriptDirectory) -> str:
    """The code's single Alembic head; more than one has no 'behind'."""
    heads = script.get_heads()
    if len(heads) != 1:
        msg = f"expected one Alembic head, found {sorted(heads)}"
        raise RuntimeError(msg)
    return heads[0]


def classify(db_revision: str | None, *, head: str, known: frozenset[str]) -> SchemaState:
    """Pure: the state of a database at *db_revision* for code at *head*."""
    if db_revision is None:
        return SchemaState.UNMIGRATED
    if db_revision == head:
        return SchemaState.CURRENT
    return SchemaState.BEHIND if db_revision in known else SchemaState.AHEAD


async def database_revision(conn: AsyncConnection) -> str | None:
    """The database's revision, or None with no version table (to_regclass never raises)."""
    table = await conn.execute(text("SELECT to_regclass('alembic_version')"))
    if table.scalar() is None:
        return None
    version = await conn.execute(text("SELECT version_num FROM alembic_version"))
    return version.scalar()


async def probe(url: str, expect: str | None) -> tuple[SchemaState, str | None, str]:
    """Connect to *url*, check it is database *expect* (when given), classify it."""
    script = ScriptDirectory(str(ROOT / "alembic"))
    head = code_head(script)
    known = frozenset(rev.revision for rev in script.walk_revisions())
    engine = create_async_engine(
        parse_database_url(url), connect_args={"timeout": CONNECT_TIMEOUT_SECONDS}
    )
    try:
        async with engine.connect() as conn:
            name = (await conn.execute(text("SELECT current_database()"))).scalar()
            if expect is not None and name != expect:
                msg = f"the configured database is {name}, not {expect}"
                raise RuntimeError(msg)
            rev = await database_revision(conn)
    finally:
        await engine.dispose()
    return classify(rev, head=head, known=known), rev, head


def main(argv: list[str] | None = None) -> int:
    """Print the state line; return the exit code the migrate hook reads."""
    parser = argparse.ArgumentParser(prog="python -m wslcb_licensing_tracker.schema_state")
    parser.add_argument(
        "--expect-database",
        metavar="NAME",
        help="refuse (exit 2) unless the URL's current_database() is NAME",
    )
    args = parser.parse_args(argv)
    url = env(DATABASE_URL_ENV)
    if not url:
        # No default database, ever: the CLI's would be prod.
        print(f"schema_state: {DATABASE_URL_ENV} is not set", file=sys.stderr)  # noqa: T201
        return EXIT_ERROR
    try:
        state, rev, head = asyncio.run(probe(url, args.expect_database))
    except Exception as e:  # noqa: BLE001  # every failure is exit 2, named on stderr
        print(f"schema_state: {e}", file=sys.stderr)  # noqa: T201
        return EXIT_ERROR
    # The CLI summary line (AGENTS.md): no DSN in it.
    print(f"{state.value} database={rev or '-'} code={head}")  # noqa: T201
    return EXIT_OK if state.can_serve else EXIT_BEHIND


if __name__ == "__main__":
    sys.exit(main())
