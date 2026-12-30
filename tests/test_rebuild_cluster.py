"""The restore and its check against real clusters (#381).

One cluster plays the old VM: migrated, with a record, the backup's role set up
by its own script, and a real ``pg_dump`` shipped to a fake bucket. The other is
the new VM, which starts empty. Both are ``pg_cluster``'s, thrown away after.

What this proves and a fake can't: the database comes back with its owner, its
grants and its settings, twice in a row; the check notices each one missing; and
a session on the target stops the restore before anything is dropped.
"""

import asyncio
import os
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest
from gcs_fakes import FakeBucket, FakeClient
from pg_cluster import Cluster, cluster
from sqlalchemy.ext.asyncio import create_async_engine

from wslcb_licensing_tracker import backup, rebuild
from wslcb_licensing_tracker.config import DATA_DIR_ENV, DATABASE_URL_ENV, ENV_PREFIX
from wslcb_licensing_tracker.rebuild import RebuildError

REPO_ROOT = Path(__file__).resolve().parents[1]
HOST = "old-vm"
PASSWORD = "it's s3cr3t"  # noqa: S105 - a test's
SNAPSHOT = "wslcb/licensinginfo/2025/2025_06_15/a.html.gz"
EXTRACT = "wslcb/licensinginfo-replay/notifications/2025-06-15/tst001-new.html.gz"
RECORD = {
    "section_type": "new_application",
    "record_date": "2025-06-15",
    "business_name": "ACME CANNABIS CO",
    "business_location": "123 MAIN ST, SEATTLE, WA 98101",
    "applicants": "ACME CANNABIS CO; JOHN DOE",
    "license_type": "CANNABIS RETAILER",
    "application_type": "NEW APPLICATION",
    "license_number": "TST001",
    "city": "SEATTLE",
    "state": "WA",
    "zip_code": "98101",
    "scraped_at": datetime(2025, 6, 15, 12, tzinfo=UTC),
}


def _etc(root: Path, data_dir: Path) -> Path:
    from urllib.parse import quote

    etc = root / "etc"
    etc.mkdir()
    (etc / ".env").write_text(
        f"{DATABASE_URL_ENV}=postgresql+asyncpg://wslcb:{quote(PASSWORD)}@localhost/wslcb\n"
        f"{DATA_DIR_ENV}={data_dir}\n"
    )
    (etc / "backup.env").write_text(
        f"{ENV_PREFIX}BACKUP_BUCKET=dumps\n{ENV_PREFIX}ARCHIVE_BUCKET=archive\n"
    )
    return etc


def _target(root: Path, server: Cluster) -> rebuild.Target:
    """``server`` as a scratch target of a host whose own data is elsewhere."""
    root.mkdir(exist_ok=True)
    (root / "installed-data").mkdir()
    (root / "data").mkdir()
    installed = rebuild.read_installed(_etc(root, root / "installed-data"))
    return rebuild.resolve_target(
        installed, port=server.port, data_dir=root / "data", socket_dir=server.socket_dir
    )


async def _seed(url) -> None:
    from wslcb_licensing_tracker.db import (
        SOURCE_TYPE_CO_REPLAY,
        SOURCE_TYPE_LIVE_SCRAPE,
        get_or_create_source,
    )
    from wslcb_licensing_tracker.pipeline import IngestOptions, ingest_record

    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            source_id = await get_or_create_source(conn, SOURCE_TYPE_LIVE_SCRAPE, SNAPSHOT)
            await get_or_create_source(conn, SOURCE_TYPE_CO_REPLAY, EXTRACT)
            assert await ingest_record(conn, RECORD, IngestOptions(source_id=source_id))
    finally:
        await engine.dispose()


ROLE_IDS = "SELECT oid FROM pg_roles WHERE rolname LIKE 'wslcb%' ORDER BY rolname"


@pytest.fixture(scope="module")
def old_role_ids():
    """The two roles' ids on the old VM, once ``shipped`` has made them."""
    return []


@pytest.fixture(scope="module")
def shipped(tmp_path_factory, old_role_ids):
    """``(client, key)``: the old VM's last backup, in a bucket."""
    root = tmp_path_factory.mktemp("old-vm")
    with cluster(root) as old:
        target = _target(root / "host", old)
        rebuild.ensure_roles(target, run_as=None, runner=subprocess.run)
        old_role_ids += old.run(ROLE_IDS).split()
        old.run("CREATE DATABASE wslcb OWNER wslcb")
        old.run("ALTER DATABASE wslcb SET work_mem = '5MB'")
        url = target.url.render_as_string(hide_password=False)
        subprocess.run(  # noqa: S603
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            check=True,
            capture_output=True,
            cwd=REPO_ROOT,
            env={**os.environ, DATABASE_URL_ENV: url},
        )
        asyncio.run(_seed(url))
        rebuild.setup_backup_role(target, run_as=None, runner=subprocess.run)
        page = target.data_dir / SNAPSHOT
        page.parent.mkdir(parents=True)
        page.write_bytes(b"page")
        os.utime(page, (0, 0))
        client = FakeClient(FakeBucket("dumps"), FakeBucket("archive"))
        summary = backup.run_backup(
            database=old.dump_dsn,
            bucket="dumps",
            archive_bucket="archive",
            prefix=HOST,
            client=client,
            workdir=root / "work",
            data_dir=target.data_dir,
            host=HOST,
        )
    return client, summary["database"]["object"].removeprefix("gs://dumps/")


@pytest.fixture(scope="module")
def new_vm(tmp_path_factory):
    root = tmp_path_factory.mktemp("new-vm")
    with cluster(root) as new:
        for other in ("other_a", "other_b"):  # so the ids differ from the old VM's
            new.run(f"CREATE ROLE {other}")
        yield new, _target(root / "host", new)


@pytest.fixture
def expects_the_setting(monkeypatch):
    """The old VM here has a database setting, which production doesn't."""
    monkeypatch.setattr(
        rebuild, "EXPECTED_SETTINGS", frozenset({("wslcb", "(all roles)", "work_mem=5MB")})
    )


@pytest.fixture(autouse=True)
def generated(monkeypatch):
    """Stand in for the replay generator, which needs years of diffs; count its runs."""
    runs = []

    def generate(target, **_kwargs):
        runs.append(target)
        path = target.data_dir / EXTRACT
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"extract")

    monkeypatch.setattr(rebuild, "regenerate_extracts", generate)
    return runs


def _restore(shipped, target, **overrides):
    client, key = shipped
    kwargs = {"key": key, "client": client, "run_as": None, "runner": subprocess.run}
    return rebuild.restore(target, **{**kwargs, **overrides})


def _problems(shipped, target):
    return rebuild.check(target, client=shipped[0], prefix=HOST)


@pytest.fixture
def restored(shipped, new_vm, expects_the_setting):
    """The new VM, restored over whatever the last test left, and sound."""
    server, target = new_vm
    _restore(shipped, target)
    assert _problems(shipped, target) == []
    return server, target


@contextmanager
def _session(server: Cluster, database: str):
    """Another client's connection, held open."""
    with subprocess.Popen(  # noqa: S603
        [  # noqa: S607
            "psql",
            "--no-psqlrc",
            "-qAt",
            f"--host={server.socket_dir}",
            f"--port={server.port}",
            "--username=postgres",
            f"--dbname={database}",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        proc.stdin.write("SELECT 'in';\n")
        proc.stdin.flush()
        assert proc.stdout.readline().strip() == "in"
        yield
        proc.stdin.close()


def test_twice_in_a_row_the_database_is_the_old_vms(restored, shipped):
    server, target = restored
    server.run("CREATE TABLE rehearsal (x int)", "wslcb")
    _restore(shipped, target)
    assert _problems(shipped, target) == []
    assert server.run("SELECT to_regclass('rehearsal') IS NULL", "wslcb") == "t"
    owner_and_acl = server.run(
        "SELECT pg_get_userbyid(datdba), datacl FROM pg_database WHERE datname = 'wslcb'"
    )
    assert owner_and_acl == "wslcb|{=Tc/wslcb,wslcb=CTc/wslcb,wslcb_backup=c/wslcb}"
    assert server.run("SELECT count(*) FROM license_records", "wslcb") == "1"
    assert (target.data_dir / SNAPSHOT).read_bytes() == b"page"
    # Analyzed: without it the planner knows nothing until autovacuum comes by.
    assert (
        server.run(
            "SELECT last_analyze IS NOT NULL FROM pg_stat_user_tables "
            "WHERE relname = 'license_records'",
            "wslcb",
        )
        == "t"
    )


def test_sound_though_the_roles_have_other_ids(restored, old_role_ids):
    """``restored`` has run the check: it compares names, never ids."""
    server, _ = restored
    assert len(old_role_ids) == 2
    assert not set(old_role_ids) & set(server.run(ROLE_IDS).split())


@pytest.mark.parametrize(
    ("break_it", "mend_it", "named"),
    [
        (
            "REVOKE CONNECT ON DATABASE wslcb FROM wslcb_backup",
            "GRANT CONNECT ON DATABASE wslcb TO wslcb_backup",
            "wslcb_backup",
        ),
        (
            "ALTER DATABASE wslcb OWNER TO postgres",
            "ALTER DATABASE wslcb OWNER TO wslcb",
            "owner",
        ),
        (
            "ALTER DATABASE wslcb RESET ALL",
            "ALTER DATABASE wslcb SET work_mem = '5MB'",
            "work_mem",
        ),
        (
            "REVOKE pg_read_all_data FROM wslcb_backup",
            "GRANT pg_read_all_data TO wslcb_backup WITH INHERIT TRUE",
            "pg_read_all_data",
        ),
        ("ALTER ROLE wslcb NOCREATEDB", "ALTER ROLE wslcb CREATEDB", "createdb"),
    ],
    ids=["grant", "owner", "setting", "membership", "createdb"],
)
def test_the_check_notices_what_is_missing(restored, shipped, break_it, mend_it, named):
    server, target = restored
    server.run(break_it)
    try:
        problems = _problems(shipped, target)
        assert problems
        assert any(named in problem for problem in problems), problems
    finally:
        server.run(mend_it)
    assert _problems(shipped, target) == []


def test_the_check_notices_the_wrong_password_and_doesnt_print_it(restored, shipped):
    server, target = restored
    server.run("ALTER ROLE wslcb PASSWORD 'another'")
    problems = _problems(shipped, target)
    assert any("log in" in problem for problem in problems), problems
    assert PASSWORD not in repr(problems)
    _restore(shipped, target)  # which puts the .env's back
    assert _problems(shipped, target) == []


def test_the_password_reaches_neither_the_servers_log_nor_ours(restored, shipped):
    """With every statement logged, as an operator might have it."""
    server, target = restored
    server.run("ALTER SYSTEM SET log_statement = 'all'")
    server.run("SELECT pg_reload_conf()")
    try:
        said = []
        _restore(shipped, target, say=said.append)
        log = server.log.read_text()
    finally:
        server.run("ALTER SYSTEM RESET log_statement")
        server.run("SELECT pg_reload_conf()")
    assert "CREATE DATABASE wslcb" in log  # it does log what the restore ran
    for secret in (PASSWORD, "s3cr3t", "SCRAM-SHA-256"):
        assert secret not in log
        assert secret not in repr(said)


def test_the_check_notices_an_empty_table_and_an_older_schema(restored, shipped):
    server, target = restored
    server.run("TRUNCATE record_sources", "wslcb")
    assert _problems(shipped, target) == ["table record_sources is empty"]
    server.run("UPDATE alembic_version SET version_num = '0001'", "wslcb")
    (problem,) = _problems(shipped, target)
    assert "0001" in problem


def test_the_extracts_no_backup_holds_are_regenerated_once(restored, shipped, generated):
    """It takes most of an hour, so a cutover's restore can't repeat the rehearsal's."""
    _, target = restored
    (target.data_dir / EXTRACT).unlink()
    assert any("source rows have no file" in problem for problem in _problems(shipped, target))
    generated.clear()
    _restore(shipped, target)
    _restore(shipped, target)
    assert len(generated) == 1
    assert _problems(shipped, target) == []


def test_the_check_notices_a_shipped_file_that_didnt_arrive(restored, shipped):
    _, target = restored
    (target.data_dir / SNAPSHOT).unlink()
    problems = _problems(shipped, target)
    assert any(SNAPSHOT in problem for problem in problems), problems


def test_refuses_a_target_with_another_connection(restored, shipped):
    """Before anything is dropped: the row written since is still there."""
    server, target = restored
    server.run("CREATE TABLE since (x int)", "wslcb")
    with (
        _session(server, "wslcb"),
        pytest.raises(RebuildError, match="1 other connection"),
    ):
        _restore(shipped, target)
    assert server.run("SELECT count(*) FROM since", "wslcb") == "0"


def test_a_session_that_slips_in_stops_the_drop(restored, shipped, monkeypatch):
    """The guard asks, then pg_restore drops. A session in between must not end
    with the dump loaded over the old tables."""
    server, target = restored
    server.run("CREATE TABLE since (x int)", "wslcb")
    monkeypatch.setattr(rebuild, "refuse_connections", lambda *_a, **_k: None)
    with _session(server, "wslcb"), pytest.raises(RebuildError, match="pg_restore"):
        _restore(shipped, target)
    assert server.run("SELECT count(*) FROM since", "wslcb") == "0"
    assert server.run("SELECT count(*) FROM license_records", "wslcb") == "1"


def test_refuses_the_live_database(shipped, new_vm):
    """The installed cluster and database, with the web app running."""
    _, scratch = new_vm
    live = replace(scratch, installed=True)

    def run(argv, **kwargs):
        if argv[0] == "systemctl":
            out = "wslcb-licensing-tracker-web.service loaded active running x\n"
            return subprocess.CompletedProcess(argv, 0, stdout=out, stderr="")
        raise AssertionError(argv)  # refused before anything else ran

    with pytest.raises(RebuildError, match=r"web\.service"):
        _restore(shipped, live, runner=run)


def test_refuses_a_dump_of_another_database(shipped, new_vm):
    """``--create`` drops the database the dump names, whatever was guarded."""
    _, target = new_vm
    other = replace(target, url=target.url.set(database="other"))
    with pytest.raises(RebuildError, match="is a dump of wslcb, not other"):
        _restore(shipped, other)
