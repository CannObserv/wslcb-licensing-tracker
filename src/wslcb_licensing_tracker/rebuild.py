"""Move this host's data to a new VM, or recover it: restore, final sync, check (#381).

Three commands (``wslcb ops rebuild-…``), each run by root with nobody typing,
and each safe to run again. The contract with whatever runs a move is the
patching-hosts skill's ``references/rebuild.md``; docs/RECOVERY.md is the runbook.

- :func:`restore` drops the database and loads one named dump over it, with the
  roles it needs, then brings back the files under ``data/``.
- :func:`sync` ships the files the nightly archive holds back as still settling,
  once nothing writes any more, and fails if any is left behind.
- :func:`check` says whether a restored host is sound. It tests only what stays
  true once the host has written more.

**What keeps production safe.** The restore reaches Postgres by the local
socket, never by a host name: until the switch, this host's name is still the
old VM. It refuses while anything is connected to the target, and, on the
target the installed ``.env`` names, while a unit that uses the database is
running. Any other target is a scratch one, which names its own port *and* its
own data directory. The guard looks at the target rather than the host, because
drills run on the production host.

**Why ``pg_restore --create``.** The database's owner, grants and settings
belong to the database itself. A restore into one made beforehand loses them,
and still exits 0. ``--create`` can't be combined with ``--single-transaction``,
so a load that fails leaves a partial database: the dump is therefore verified
before anything is dropped, and the way out is to run the command again.
"""

import asyncio
import base64
import fcntl
import gzip
import hashlib
import hmac
import logging
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from alembic.script import ScriptDirectory
from google.cloud import storage
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from .backup import (
    ARCHIVE_BUCKET_ENV,
    ARCHIVE_ROOTS,
    BUCKET_ENV,
    LIST_TIMEOUT_SECONDS,
    PG_DUMP_TIMEOUT_SECONDS,
    PREFIX_ENV,
    QUERY_TIMEOUT_SECONDS,
    UPLOAD_TIMEOUT_SECONDS,
    Runner,
    archive_candidates,
    b64_md5_file,
    make_storage_client,
    mirror_archive,
    parse_toc,
)
from .config import CODE_ROOT, DATA_DIR_ENV, DATABASE_URL_ENV, env
from .replay_extracts import REPLAY_SUBDIR
from .restore import RestoreError, as_user, fetch
from .schema_state import CONNECT_TIMEOUT_SECONDS, code_head, database_revision

logger = logging.getLogger(__name__)

#: Where the host keeps its env files and the backup's key.
ETC_DIR = Path("/etc/wslcb-licensing-tracker")
KEY_FILE = "co-wslcb-backup.json"
SOCKET_DIR = "/var/run/postgresql"
DEFAULT_PORT = 5432
SUPERUSER = "postgres"
BACKUP_ROLE = "wslcb_backup"
BACKUP_ROLE_SCRIPT = CODE_ROOT / "scripts" / "setup-backup-role.sql"

#: Set by whatever runs a move: one ``<unit> <object>`` line per backup unit.
OBJECTS_ENV = "REBUILD_OBJECTS"
UNIT_PREFIX = "wslcb-licensing-tracker-"
BACKUP_UNIT = f"{UNIT_PREFIX}backup.service"
#: The units that never open the database. Any other running one stops a
#: restore: the timers too, since each starts something that does. The health
#: check's restarts a stopped web app within five minutes.
NOT_DATABASE_USERS = (f"{UNIT_PREFIX}drift.",)
#: The units that never write under ``data/``. Any other running one stops the
#: sync. The backup's timer has to stay on: the last backup comes after the sync.
NOT_WRITERS = (
    *NOT_DATABASE_USERS,
    f"{UNIT_PREFIX}web.",
    f"{UNIT_PREFIX}healthcheck.",
    f"{UNIT_PREFIX}backup.",
)

# What belongs to the database itself, written down from production on
# 2026-12-30 (pg_database and pg_db_role_setting). A deliberate change there is
# made here too.
EXPECTED_OWNER = "wslcb"
#: ``(grantee, privilege, grant option)``.
EXPECTED_GRANTS = frozenset(
    {
        ("PUBLIC", "CONNECT", False),
        ("PUBLIC", "TEMPORARY", False),
        ("wslcb", "CONNECT", False),
        ("wslcb", "CREATE", False),
        ("wslcb", "TEMPORARY", False),
        (BACKUP_ROLE, "CONNECT", False),
    }
)
#: ``(database, role, setting)``.
EXPECTED_SETTINGS: frozenset[tuple[str, str, str]] = frozenset()

#: Never empty on a host that has scraped once.
MAIN_TABLES = (
    "license_records",
    "sources",
    "record_sources",
    "locations",
    "entities",
    "record_entities",
    "record_endorsements",
    "license_endorsements",
)

#: Every ``sources`` row's file. A ``manual`` row names a repair, never a file.
SOURCE_PATHS = (
    "SELECT s.snapshot_path FROM sources s JOIN source_types t ON t.id = s.source_type_id "
    "WHERE t.slug <> 'manual' AND s.snapshot_path IS NOT NULL"
)

_LOOPBACK = (None, "localhost", "127.0.0.1", "::1")
#: What asyncpg would take from a URL's query over the URL's own parts.
_OVERRIDES = frozenset({"host", "port", "user", "password", "database"})
_KEY_RE = re.compile(r"(?:daily|monthly)/(?P<host>[^/].*)/[^/]+\.dump")
_ROLE_ATTRIBUTES = (
    "rolcanlogin",
    "rolinherit",
    "rolcreatedb",
    "rolsuper",
    "rolcreaterole",
    "rolreplication",
    "rolbypassrls",
)
_STAGING = ".rebuild-restore"
_SCRAM_ITERATIONS = 4096
#: Replaying 1,365 approvals diffs (2.8 GB unpacked) took 43 minutes in all (#154).
_EXTRACTS_TIMEOUT_SECONDS = 3 * 3600
#: How many files or units a message names.
_NAMED = 5


class RebuildError(Exception):
    """Anything that means the command didn't do all it's for."""


def _named(items: Iterable[str]) -> str:
    items = list(items)
    more = len(items) - _NAMED
    return "; ".join(items[:_NAMED]) + (f"; and {more} more" if more > 0 else "")


# --- what is installed, and what is aimed at ---


def read_env_file(path: Path) -> dict[str, str]:
    """``KEY=VALUE`` lines, one pair of quotes stripped, as ``EnvironmentFile=`` reads them."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        msg = f"cannot read {path}: {exc.strerror}"
        raise RebuildError(msg) from exc
    values = {}
    for line in lines:
        key, equals, value = line.strip().partition("=")
        if not equals or key.startswith(("#", ";")):
            continue
        if len(value) > 1 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value
    return values


@dataclass(frozen=True)
class Installed:
    """What the host's own env files name. ``URL`` masks its password when printed."""

    url: URL
    data_dir: Path
    dump_bucket: str
    archive_bucket: str
    #: The archive's key prefix; None means the hostname, as for the backup.
    prefix: str | None
    key_path: Path
    contact: Mapping[str, str] = field(repr=False)

    @property
    def port(self) -> int:
        """The installed cluster's port."""
        return self.url.port or DEFAULT_PORT

    def client(self) -> storage.Client:
        """The GCS client, by the backup's own key."""
        return make_storage_client(key_path=self.key_path, environ=self.contact)


def _database_url(raw: str) -> URL:
    try:
        url = make_url(raw)
    except (ArgumentError, ValueError):  # ValueError: a port that isn't a number
        url = None
    if url is None or "@" in (url.host or ""):
        # No part of it is echoed: the password's tail can be in any of them.
        msg = f"{DATABASE_URL_ENV} is not a database URL; an @ in the password is written %40"
        raise RebuildError(msg)
    if url.host not in _LOOPBACK:
        msg = (
            f"{DATABASE_URL_ENV} names host {url.host}; it must be localhost. In a move, this "
            "host's own name is still the old VM"
        )
        raise RebuildError(msg)
    if named := sorted(_OVERRIDES & url.query.keys()):
        msg = f"{DATABASE_URL_ENV} sets {', '.join(named)} in its query, over what it names"
        raise RebuildError(msg)
    for part, value in (("role", url.username), ("password", url.password)):
        if not value:
            msg = f"{DATABASE_URL_ENV} names no {part}"
            raise RebuildError(msg)
    if not url.database:
        msg = f"{DATABASE_URL_ENV} names no database"
        raise RebuildError(msg)
    # Said outright: asyncpg fills a gap from PGHOST and PGPORT.
    return url.set(host=url.host or "localhost", port=url.port or DEFAULT_PORT)


def read_installed(etc: Path = ETC_DIR) -> Installed:
    """Read ``.env`` and ``backup.env``: this process's own environment is never used."""
    app, backup = read_env_file(etc / ".env"), read_env_file(etc / "backup.env")
    values = {
        DATABASE_URL_ENV: env(DATABASE_URL_ENV, environ=app),
        DATA_DIR_ENV: env(DATA_DIR_ENV, environ=app),
        BUCKET_ENV: env(BUCKET_ENV, environ=backup),
        ARCHIVE_BUCKET_ENV: env(ARCHIVE_BUCKET_ENV, environ=backup),
    }
    unset = [name for name, value in values.items() if not value]
    if unset:
        msg = f"not set under {etc}: {', '.join(unset)}"
        raise RebuildError(msg)
    return Installed(
        url=_database_url(values[DATABASE_URL_ENV]),
        data_dir=Path(values[DATA_DIR_ENV]),
        dump_bucket=values[BUCKET_ENV],
        archive_bucket=values[ARCHIVE_BUCKET_ENV],
        prefix=env(PREFIX_ENV, environ=backup) or None,
        key_path=etc / KEY_FILE,
        contact=backup,
    )


@dataclass(frozen=True)
class Target:
    """The database and data directory a restore writes, or a check reads."""

    #: The app role's URL on this target: always the ``.env``'s role and password.
    url: URL
    data_dir: Path
    #: Whether this is the cluster and database the installed ``.env`` names.
    installed: bool
    dump_bucket: str = ""
    archive_bucket: str = ""
    socket_dir: str = SOCKET_DIR

    @property
    def port(self) -> int:
        """The target cluster's port."""
        return self.url.port or DEFAULT_PORT

    @property
    def database(self) -> str:
        """The database's name."""
        return self.url.database or ""

    @property
    def role(self) -> str:
        """The app's role, the database's owner."""
        return self.url.username or ""


def resolve_target(
    installed: Installed,
    *,
    port: int | None,
    data_dir: Path | None,
    socket_dir: str = SOCKET_DIR,
) -> Target:
    """The installed target, or a scratch one that shares nothing with it.

    A scratch target names both its port and its data directory. With the port
    alone, a drill on the production host would write into production's ``data/``.
    """
    if (port is None) != (data_dir is None):
        msg = "a scratch target needs both --port and --data-dir; the installed one, neither"
        raise RebuildError(msg)
    scratch = port is not None and data_dir is not None
    if scratch:
        if port == installed.port:
            msg = f"port {port} is the installed cluster; a scratch target needs its own"
            raise RebuildError(msg)
        mine, theirs = data_dir.resolve(), installed.data_dir.resolve()
        if mine.is_relative_to(theirs) or theirs.is_relative_to(mine):
            msg = f"{data_dir} overlaps the installed data directory; a scratch one needs its own"
            raise RebuildError(msg)
    return Target(
        url=installed.url.set(port=port) if scratch else installed.url,
        data_dir=data_dir.absolute() if scratch else installed.data_dir,
        installed=not scratch,
        dump_bucket=installed.dump_bucket,
        archive_bucket=installed.archive_bucket,
        socket_dir=socket_dir,
    )


def objects_of_the_move() -> str | None:
    """What the move set, unless ``sudo`` dropped it."""
    return os.environ.get(OBJECTS_ENV)


def choose_object(key: str | None, objects: str | None) -> str:
    """The dump to restore: ``--object``, or a move's ``REBUILD_OBJECTS``. Never the latest."""
    lines = [line.split() for line in (objects or "").splitlines() if line.strip()]
    if lines:
        if [line[:1] for line in lines] != [[BACKUP_UNIT]] or len(lines[0]) != 2:  # noqa: PLR2004
            msg = f"{OBJECTS_ENV} must hold one line, '{BACKUP_UNIT} <object>'; got {objects!r}"
            raise RebuildError(msg)
        named = lines[0][1]
        if key is not None and key != named:
            msg = f"--object {key} differs from {OBJECTS_ENV}'s {named}"
            raise RebuildError(msg)
        key = named
    if key is None:
        msg = (
            f"no dump named: {OBJECTS_ENV} is unset and there's no --object. sudo drops the "
            f"variable unless it's given --preserve-env={OBJECTS_ENV}"
        )
        raise RebuildError(msg)
    if not _KEY_RE.fullmatch(key):
        msg = f"{key} is not a dump's object key (daily/<host>/<stamp>.dump)"
        raise RebuildError(msg)
    return key


def archive_prefix(key: str) -> str:
    """The host that shipped ``key``, which is also its archive's prefix."""
    match = _KEY_RE.fullmatch(key)
    if match is None:
        msg = f"{key} is not a dump's object key"
        raise RebuildError(msg)
    return match["host"]


# --- running programs ---


def _run(what: str, runner: Runner, argv: list[str], **kwargs) -> str:  # noqa: ANN003
    """Run ``argv``; its stdout, or a :class:`RebuildError` with stderr's last lines."""
    kwargs.setdefault("timeout", QUERY_TIMEOUT_SECONDS)
    try:
        result = runner(argv, capture_output=True, text=True, check=False, **kwargs)
    except (OSError, subprocess.TimeoutExpired) as exc:
        # Not str(exc): a timeout's names the whole argv.
        msg = f"{what} failed: {type(exc).__name__}"
        raise RebuildError(msg) from exc
    if result.returncode != 0:
        tail = " | ".join((result.stderr or "").strip().splitlines()[-3:])
        msg = f"{what} exited {result.returncode}: {tail}"
        raise RebuildError(msg)
    return result.stdout or ""


def _connection(target: Target, database: str) -> list[str]:
    """The superuser, by the local socket: said outright, so no ``PG*`` variable decides."""
    return [
        "--no-password",
        f"--host={target.socket_dir}",
        f"--port={target.port}",
        f"--username={SUPERUSER}",
        f"--dbname={database}",
    ]


def _psql(  # noqa: PLR0913
    target: Target,
    sql: str,
    *,
    run_as: str | None,
    runner: Runner,
    database: str = "postgres",
    variables: Mapping[str, str] | None = None,
    timeout: int = QUERY_TIMEOUT_SECONDS,
) -> str:
    """Run ``sql`` from stdin, as the superuser, stopping at the first error."""
    argv = [
        "psql",
        "--no-psqlrc",
        "--quiet",
        "--tuples-only",
        "--no-align",
        "--set=ON_ERROR_STOP=1",
        "--set=VERBOSITY=terse",  # an error never quotes the statement
        *(f"--set={name}={value}" for name, value in (variables or {}).items()),
        *_connection(target, database),
    ]
    return _run("psql", runner, as_user(argv, run_as), input=sql, timeout=timeout)


# --- the guard ---


def active_units(never: tuple[str, ...], *, runner: Runner) -> list[str]:
    """The project's running services and timers, but those whose names start as ``never`` do."""
    argv = [
        "systemctl",
        "list-units",
        f"{UNIT_PREFIX}*",
        "--type=service,timer",
        "--state=active,activating,reloading,deactivating",
        "--plain",
        "--no-legend",
        "--no-pager",
    ]
    units = [line.split()[0] for line in _run("systemctl", runner, argv).splitlines() if line]
    return [unit for unit in units if not unit.startswith(never)]


def refuse_running_units(target: Target, *, runner: Runner) -> None:
    """Refuse the installed target while anything that uses its database is running."""
    if not target.installed:
        return
    if units := active_units(NOT_DATABASE_USERS, runner=runner):
        msg = (
            f"{target.database} on port {target.port} is this host's own database, and it is in "
            f"use; stop these first: {', '.join(units)}"
        )
        raise RebuildError(msg)


def refuse_connections(target: Target, *, run_as: str | None, runner: Runner) -> None:
    """Refuse while anything else is connected to the target database.

    An autovacuum worker doesn't count: ``DROP DATABASE`` ends it itself.
    """
    out = _psql(
        target,
        "SELECT pid, coalesce(usename, '-'), application_name FROM pg_stat_activity "
        "WHERE datname = :'db' AND backend_type <> 'autovacuum worker' ORDER BY pid;\n",
        run_as=run_as,
        runner=runner,
        variables={"db": target.database},
    )
    if sessions := out.split("\n")[:-1]:
        msg = (
            f"{len(sessions)} other connection(s) to {target.database} on port {target.port} "
            f"(pid|role|application): {_named(sessions)}"
        )
        raise RebuildError(msg)


# --- the roles ---


def scram_verifier(password: str, *, salt: bytes | None = None) -> str:
    r"""The SCRAM-SHA-256 verifier Postgres stores for ``password`` (RFC 5803).

    Made here, as psql's ``\password`` does, so the password itself never
    reaches the server, whose log can hold the statement. ASCII only: anything
    else needs SASLprep first.
    """
    if not password.isascii():
        msg = "the password in .env is not ASCII, which this command can't set"
        raise RebuildError(msg)
    salt = secrets.token_bytes(16) if salt is None else salt
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _SCRAM_ITERATIONS)
    stored = hashlib.sha256(hmac.digest(salted, b"Client Key", "sha256")).digest()
    server = hmac.digest(salted, b"Server Key", "sha256")
    b64 = [base64.b64encode(part).decode() for part in (salt, stored, server)]
    return f"SCRAM-SHA-256${_SCRAM_ITERATIONS}:{b64[0]}${b64[1]}:{b64[2]}"


def ensure_roles(target: Target, *, run_as: str | None, runner: Runner) -> None:
    """Create the two roles the dump refers to, and give the app's its password.

    ``wslcb_backup`` gets the rest from its own script once the database is
    back: that script grants on the database it runs in.
    """
    sql = f"""\
SET log_statement = 'none';
SET log_min_duration_statement = -1;
SET log_min_error_statement = 'panic';
SELECT format('CREATE ROLE %I', :'app')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app')
\\gexec
SELECT format('CREATE ROLE %I LOGIN', :'backup')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'backup')
\\gexec
ALTER ROLE :"app" WITH LOGIN CREATEDB INHERIT NOSUPERUSER NOCREATEROLE
  NOREPLICATION NOBYPASSRLS PASSWORD '{scram_verifier(target.url.password or "")}';
"""
    _psql(
        target,
        sql,
        run_as=run_as,
        runner=runner,
        variables={"app": target.role, "backup": BACKUP_ROLE},
    )


def setup_backup_role(target: Target, *, run_as: str | None, runner: Runner) -> None:
    """Run the backup role's own script, which can run again."""
    _psql(
        target,
        BACKUP_ROLE_SCRIPT.read_text(encoding="utf-8"),
        run_as=run_as,
        runner=runner,
        database=target.database,
    )


# --- the database ---


def refuse_other_database(dump: Path, key: str, target: Target, *, runner: Runner) -> None:
    """Refuse a dump of another database: ``--create`` drops the one the *dump* names."""
    toc = parse_toc(_run("pg_restore --list", runner, ["pg_restore", "--list", str(dump)]))
    if toc.database != target.database:
        msg = f"{key} is a dump of {toc.database}, not {target.database}"
        raise RebuildError(msg)


def load(dump: Path, target: Target, *, run_as: str | None, runner: Runner) -> None:
    """Drop the database if it's there, create it as the dump has it, and load it.

    The dump goes in on stdin, so ``postgres`` never reads a file root wrote.
    ``--exit-on-error`` matters most at the drop: it fails while a session is
    open, and without the flag the data would load over the old tables.
    """
    argv = [
        "pg_restore",
        "--clean",
        "--if-exists",
        "--create",
        "--exit-on-error",
        *_connection(target, "postgres"),
    ]
    with dump.open("rb") as handle:
        _run(
            "pg_restore",
            runner,
            as_user(argv, run_as),
            stdin=handle,
            timeout=PG_DUMP_TIMEOUT_SECONDS,
        )


def vacuum_analyze(target: Target, *, run_as: str | None, runner: Runner) -> None:
    """Fresh statistics, and a visibility map for the index-only scans."""
    _psql(
        target,
        "VACUUM (ANALYZE);\n",
        run_as=run_as,
        runner=runner,
        database=target.database,
        timeout=PG_DUMP_TIMEOUT_SECONDS,
    )


# --- the files ---


@dataclass
class FilesResult:
    """One pass of :func:`restore_files`."""

    written: int = 0
    present: int = 0
    failures: list[str] = field(default_factory=list)


def _gz_sibling(path: Path) -> Path:
    return path.with_name(f"{path.name}.gz")


def _holds(path: Path, md5: str) -> bool | None:
    """Whether ``path`` has those bytes; None when it isn't there.

    A file ``compress-*`` has since renamed to ``.gz`` counts, by what it
    decompresses to: the bucket keeps the object under the old name.
    """
    if path.is_file():
        return b64_md5_file(path) == md5
    sibling = _gz_sibling(path)
    if not sibling.is_file():
        return None
    digest = hashlib.md5(usedforsecurity=False)
    try:
        with gzip.open(sibling, "rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except (OSError, EOFError):
        return False
    return base64.b64encode(digest.digest()).decode() == md5


def _archive_listing(
    client: storage.Client, bucket: str, prefix: str
) -> list[tuple[str, storage.Blob]]:
    """``(relpath, blob)`` for one host's archive, a ``.gz`` before the name it replaced."""
    under = f"{prefix.strip('/')}/"
    listing = client.list_blobs(bucket, prefix=under, timeout=LIST_TIMEOUT_SECONDS)
    found = [(blob.name.removeprefix(under), blob) for blob in listing]
    return sorted(found, key=lambda item: (not item[0].endswith(".gz"), item[0]))


def _make_parents(root: Path, parent: Path, owner: os.stat_result) -> None:
    """Create the missing directories from ``root`` down to ``parent``, as ``owner``'s."""
    missing = []
    while parent != root and not parent.exists():
        missing.append(parent)
        parent = parent.parent
    for directory in reversed(missing):
        directory.mkdir()
        directory.chmod(0o755)
        os.chown(directory, owner.st_uid, owner.st_gid)


def _install(blob: storage.Blob, path: Path, staging: Path, owner: os.stat_result) -> None:
    """Download beside the tree, prove the md5, then link into place.

    ``link`` never replaces a file, and a run killed part-way leaves nothing at
    the final name for the next one to find different.
    """
    staged = staging / "file"
    staged.unlink(missing_ok=True)
    with staged.open("xb") as handle:
        blob.download_to_file(handle, timeout=UPLOAD_TIMEOUT_SECONDS)
        os.fchmod(handle.fileno(), 0o644)
        os.fchown(handle.fileno(), owner.st_uid, owner.st_gid)
    if b64_md5_file(staged) != blob.md5_hash:
        msg = "md5 does not match the bucket's"
        raise RebuildError(msg)
    os.link(staged, path)


def _require_data_dir(data_dir: Path) -> os.stat_result:
    """The data directory's ``stat``: its owner is who every file is written for."""
    if not data_dir.is_dir():
        msg = f"{data_dir} doesn't exist; create it first, owned by the app's user (README.md)"
        raise RebuildError(msg)
    owner = data_dir.stat()
    if owner.st_uid == 0:
        msg = f"{data_dir} is owned by root; it must be the app's user's (README.md)"
        raise RebuildError(msg)
    return owner


@contextmanager
def only_run(data_dir: Path) -> Iterator[None]:
    """Hold ``data_dir`` for one restore, or refuse. The lock goes with the process."""
    held = os.open(data_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            msg = f"another rebuild-restore is running on {data_dir}; wait for it to end"
            raise RebuildError(msg) from None
        yield
    finally:
        os.close(held)


def restore_files(client: storage.Client, bucket: str, prefix: str, data_dir: Path) -> FilesResult:
    """Bring back every archived file that isn't there, as the data directory's owner.

    A file that is there with other bytes is a failure, never an overwrite.
    One bad file doesn't stop the rest.
    """
    owner = _require_data_dir(data_dir)
    root = data_dir.resolve()
    listing = _archive_listing(client, bucket, prefix)
    if not listing:
        msg = f"no files for {prefix} in gs://{bucket}"
        raise RebuildError(msg)
    for relpath, blob in listing:
        if ".." in PurePosixPath(relpath).parts or not (root / relpath).resolve().is_relative_to(
            root
        ):
            msg = f"gs://{bucket}/{blob.name} escapes {data_dir}; refusing it"
            raise RebuildError(msg)
    result = FilesResult()
    staging = root / _STAGING
    if staging.exists():
        shutil.rmtree(staging)  # a killed run's
    staging.mkdir(mode=0o700)
    try:
        for relpath, blob in listing:
            path = root / relpath
            try:
                held = _holds(path, blob.md5_hash)
                if held:
                    result.present += 1
                elif held is None:
                    _make_parents(root, path.parent, owner)
                    _install(blob, path, staging, owner)
                    result.written += 1
                else:
                    result.failures.append(f"{relpath} is there with other bytes than the archive")
            except Exception as exc:  # noqa: BLE001 — one file must not stop the rest
                result.failures.append(f"{relpath}: {exc}")
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return result


# --- the replay extracts ---


def _source_paths(target: Target, *, run_as: str | None, runner: Runner) -> list[str]:
    """Every ``sources`` row's file."""
    out = _psql(
        target,
        f"{SOURCE_PATHS};\n",
        run_as=run_as,
        runner=runner,
        database=target.database,
    )
    return out.splitlines()


def missing_files(paths: Iterable[str], data_dir: Path) -> list[str]:
    """The ``sources`` paths with neither the file nor its ``.gz``."""
    return [
        path
        for path in paths
        if not (data_dir / path).is_file() and not _gz_sibling(data_dir / path).is_file()
    ]


def regenerate_extracts(target: Target, *, runner: Runner, euid: int | None = None) -> None:
    """Rebuild ``licensinginfo-replay/``, which no backup takes, from the restored diffs.

    As the data directory's owner, in a process of its own: root would leave
    files the app can't replace. The URL goes by env, never argv.
    """
    owner = target.data_dir.stat()
    argv = [
        sys.executable,
        "-m",
        "wslcb_licensing_tracker.cli",
        "ingest",
        "generate-replay-extracts",
    ]
    if (os.geteuid() if euid is None else euid) == 0:
        ids = [f"--reuid={owner.st_uid}", f"--regid={owner.st_gid}", "--init-groups"]
        argv = ["setpriv", *ids, "--", *argv]
    _run(
        "generate-replay-extracts",
        runner,
        argv,
        cwd=CODE_ROOT,
        env={
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            DATABASE_URL_ENV: target.url.render_as_string(hide_password=False),
            DATA_DIR_ENV: str(target.data_dir),
        },
        timeout=_EXTRACTS_TIMEOUT_SECONDS,
    )


# --- the three commands ---


def _restore_held(  # noqa: PLR0913
    target: Target,
    *,
    key: str,
    client: storage.Client,
    run_as: str | None,
    runner: Runner,
    say: Callable[[str], None],
) -> None:
    """:func:`restore`, with the data directory held."""
    pg = {"run_as": run_as, "runner": runner}
    with tempfile.TemporaryDirectory(prefix="wslcb-rebuild-") as work:
        try:
            dump = fetch(client, target.dump_bucket, key, Path(work), runner=runner)
        except RestoreError as exc:
            raise RebuildError(str(exc)) from exc
        refuse_other_database(dump, key, target, runner=runner)
        say(f"fetched and verified {key}")
        ensure_roles(target, **pg)
        # Again: the fetch took a while, and this is the last moment to refuse.
        refuse_running_units(target, runner=runner)
        refuse_connections(target, **pg)
        load(dump, target, **pg)
    setup_backup_role(target, **pg)
    vacuum_analyze(target, **pg)
    say(f"restored {target.database} on port {target.port}")

    files = restore_files(client, target.archive_bucket, archive_prefix(key), target.data_dir)
    say(f"files: {files.written} written, {files.present} already there")
    if files.failures:
        msg = f"{len(files.failures)} file(s) not restored: {_named(files.failures)}"
        raise RebuildError(msg)

    paths = _source_paths(target, **pg)
    if any(path.startswith(f"{REPLAY_SUBDIR}/") for path in missing_files(paths, target.data_dir)):
        say("regenerating the replay extracts, which no backup holds: about 45 minutes")
        regenerate_extracts(target, runner=runner)
        vacuum_analyze(target, **pg)  # it rewrote a row for each extract
        say("replay extracts regenerated")


def restore(  # noqa: PLR0913 — every collaborator is injectable for the tests
    target: Target,
    *,
    key: str,
    client: storage.Client,
    run_as: str | None = SUPERUSER,
    runner: Runner | None = None,
    say: Callable[[str], None] = logger.info,
) -> None:
    """Load ``key`` over the target's database, then bring back its host's files.

    Raises on the first thing that goes wrong with the database. Whatever the
    files do, the database is left loaded and analyzed.
    """
    runner = runner if runner is not None else subprocess.run
    pg = {"run_as": run_as, "runner": runner}

    refuse_running_units(target, runner=runner)
    refuse_connections(target, **pg)
    _require_data_dir(target.data_dir)
    with only_run(target.data_dir):
        _restore_held(target, key=key, client=client, run_as=run_as, runner=runner, say=say)


@dataclass(frozen=True)
class SyncResult:
    """What :func:`sync` shipped and proved."""

    uploaded: int
    #: Files found in the archive, byte for byte, by the second pass.
    verified: int
    #: Files under ``data/`` that no backup takes, but for the replay extracts.
    out_of_scope: list[str]


def _links_and_specials(data_dir: Path) -> list[str]:
    """What the archive's own walk passes over inside its roots."""
    found = []
    for root in ARCHIVE_ROOTS:
        base = data_dir / root
        if base.is_symlink():
            found.append(root)
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            paths = [Path(dirpath) / name for name in (*dirnames, *filenames)]
            found += [
                path.relative_to(data_dir).as_posix()
                for path in paths
                if path.is_symlink() or not (path.is_file() or path.is_dir())
            ]
    return sorted(found)


def _out_of_scope(data_dir: Path) -> list[str]:
    scope = tuple(f"{root}/" for root in (*ARCHIVE_ROOTS, REPLAY_SUBDIR))
    found = []
    for dirpath, dirnames, filenames in os.walk(data_dir):
        here = Path(dirpath).relative_to(data_dir)
        dirnames[:] = [d for d in dirnames if not f"{(here / d).as_posix()}/".startswith(scope)]
        found += [(here / name).as_posix() for name in filenames]
    return sorted(found)


def sync(
    installed: Installed,
    *,
    client: storage.Client,
    host: str,
    runner: Runner | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> SyncResult:
    """Ship every archived file, settled or not, and prove that none is left behind.

    For the moment after the last writer has stopped. The nightly run holds
    back files changed in the last minutes, or the last day (#273). Two passes:
    the second ships nothing, and finds every file in the bucket by its md5.
    """
    runner = runner if runner is not None else subprocess.run
    if units := active_units(NOT_WRITERS, runner=runner):
        msg = f"something may still be writing; stop these first: {', '.join(units)}"
        raise RebuildError(msg)
    data_dir = installed.data_dir
    if not archive_candidates(data_dir):
        msg = f"no files to ship under {data_dir}"
        raise RebuildError(msg)
    first, second = (
        mirror_archive(
            bucket=installed.archive_bucket,
            prefix=installed.prefix or host,
            client=client,
            data_dir=data_dir,
            host=host,
            now=now,
            settle=False,
        )
        for _ in range(2)
    )
    if second.failures:
        msg = f"{len(second.failures)} file(s) left behind: {_named(second.failures)}"
        raise RebuildError(msg)
    if second.uploaded:
        msg = f"{second.uploaded} file(s) appeared during the sync: something is still writing"
        raise RebuildError(msg)
    if skipped := _links_and_specials(data_dir):
        msg = f"left behind, not regular files: {_named(skipped)}"
        raise RebuildError(msg)
    return SyncResult(first.uploaded, second.unchanged, _out_of_scope(data_dir))


def archive_problems(client: storage.Client, bucket: str, prefix: str, data_dir: Path) -> list[str]:
    """Whether every file ``prefix``'s host shipped is under ``data_dir``, byte for byte."""
    listing = _archive_listing(client, bucket, prefix)
    if not listing:
        return [f"no files for {prefix} in gs://{bucket}: nothing to compare with"]
    held = {relpath: _holds(data_dir / relpath, blob.md5_hash) for relpath, blob in listing}
    problems = []
    for state, what in ((None, "missing from"), (False, "different in")):
        if bad := [relpath for relpath, value in held.items() if value is state]:
            problems.append(
                f"{len(bad)} of {len(listing)} archived files {what} {data_dir}: {_named(bad)}"
            )
    return problems


async def _role_problems(conn: AsyncConnection, app: str) -> list[str]:
    expected = {
        app: {"rolcanlogin", "rolinherit", "rolcreatedb"},
        BACKUP_ROLE: {"rolcanlogin", "rolinherit"},
    }
    problems = []
    for role, holds in expected.items():
        columns = ", ".join(_ROLE_ATTRIBUTES)
        row = (
            await conn.execute(
                text(f"SELECT {columns} FROM pg_roles WHERE rolname = :role"), {"role": role}
            )
        ).one_or_none()
        if row is None:
            problems.append(f"role {role} doesn't exist")
            continue
        problems += [
            f"role {role}: {name.removeprefix('rol')} is {value}, not {name in holds}"
            for name, value in row._mapping.items()  # noqa: SLF001 — SQLAlchemy's public name
            if value is not (name in holds)
        ]
        if role == BACKUP_ROLE:
            reads = await conn.execute(
                text("SELECT pg_has_role(:role, 'pg_read_all_data', 'USAGE')"), {"role": role}
            )
            if not reads.scalar():
                problems.append(f"role {role} is not a member of pg_read_all_data")
    return problems


async def _ownership_problems(conn: AsyncConnection) -> list[str]:
    """``datdba``, ``datacl`` and ``pg_db_role_setting`` against what production has."""
    problems = []
    owner = (
        await conn.execute(
            text(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()"
            )
        )
    ).scalar()
    if owner != EXPECTED_OWNER:
        problems.append(f"the database's owner is {owner}, not {EXPECTED_OWNER}")
    # An empty datacl gives no rows here, so it reads as every grant missing.
    grants = await conn.execute(
        text(
            "SELECT CASE a.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END, "
            "a.privilege_type, a.is_grantable "
            "FROM pg_database d, aclexplode(d.datacl) a WHERE d.datname = current_database()"
        )
    )
    settings = await conn.execute(
        text(
            "SELECT coalesce(d.datname, '(all databases)'), coalesce(r.rolname, '(all roles)'), "
            "unnest(s.setconfig) FROM pg_db_role_setting s "
            "LEFT JOIN pg_database d ON d.oid = s.setdatabase "
            "LEFT JOIN pg_roles r ON r.oid = s.setrole "
            "WHERE s.setdatabase = 0 OR d.datname = current_database()"
        )
    )
    for what, found, expected in (
        ("grant on the database", {tuple(row) for row in grants}, EXPECTED_GRANTS),
        ("setting", {tuple(row) for row in settings}, EXPECTED_SETTINGS),
    ):
        problems += [f"{what} missing: {item}" for item in sorted(expected - found)]
        problems += [f"{what} not expected: {item}" for item in sorted(found - expected)]
    return problems


async def _content_problems(conn: AsyncConnection, data_dir: Path) -> list[str]:
    problems = []
    head = code_head(ScriptDirectory(str(CODE_ROOT / "alembic")))
    revision = await database_revision(conn)
    if revision != head:
        return [f"the schema is at {revision}, and this release's is {head}"]
    for table in MAIN_TABLES:
        found = await conn.execute(text(f"SELECT EXISTS (SELECT 1 FROM {table})"))
        if not found.scalar():
            problems.append(f"table {table} is empty")
    paths = list((await conn.execute(text(SOURCE_PATHS))).scalars())
    if missing := missing_files(paths, data_dir):
        problems.append(
            f"{len(missing)} of {len(paths)} source rows have no file under {data_dir}: "
            f"{_named(missing)}"
        )
    return problems


async def _database_problems(target: Target) -> list[str]:
    """Everything the app's own role can see. Its login proves the password in ``.env``."""
    engine = create_async_engine(target.url, connect_args={"timeout": CONNECT_TIMEOUT_SECONDS})
    try:
        conn = engine.connect()
        try:
            await conn.start()
        except Exception as exc:  # noqa: BLE001 — asyncpg's, SQLAlchemy's and the socket's
            return [
                f"{target.role} can't log in to {target.database} on port {target.port} with "
                f"the password in .env: {type(exc).__name__}: {exc}"
            ]
        try:
            return [
                *await _role_problems(conn, target.role),
                *await _ownership_problems(conn),
                *await _content_problems(conn, target.data_dir),
            ]
        finally:
            await conn.close()
    finally:
        await engine.dispose()


def check(target: Target, *, client: storage.Client, prefix: str) -> list[str]:
    """What is wrong with a restored host; empty when it is sound.

    ``prefix`` is the host whose archive the files came from.
    """
    return [
        *asyncio.run(_database_problems(target)),
        *archive_problems(client, target.archive_bucket, prefix, target.data_dir),
    ]
