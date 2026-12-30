"""Tests for rebuild.py: the restore, final sync and check of a move (#381).

Everything here runs against fakes. What only a real server can answer (the
owner, the grants, a second run over the first, another session on the target)
is ``test_rebuild_cluster.py``'s.
"""

import gzip
import os
import re
import stat
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from gcs_fakes import FakeBucket, FakeClient

from wslcb_licensing_tracker import rebuild
from wslcb_licensing_tracker.config import ENV_PREFIX
from wslcb_licensing_tracker.rebuild import RebuildError

REPO_ROOT = Path(__file__).resolve().parents[1]
HOST = "wslcb-licensing-tracker"
KEY = f"daily/{HOST}/20261230T162337Z.dump"
UNIT = "wslcb-licensing-tracker-backup.service"
NOW = datetime(2026, 12, 30, 20, 0, 0, tzinfo=UTC)
PASSWORD = "s3cr3t"  # noqa: S105 - a test's


@pytest.fixture
def data_dir(tmp_path):
    path = tmp_path / "data"
    path.mkdir()
    return path


@pytest.fixture
def etc(tmp_path, data_dir):
    """A host's ``/etc/wslcb-licensing-tracker``."""
    path = tmp_path / "etc"
    path.mkdir()
    (path / ".env").write_text(
        f"{ENV_PREFIX}DATABASE_URL=postgresql+asyncpg://wslcb:{PASSWORD}@localhost/wslcb\n"
        f"{ENV_PREFIX}DATA_DIR={data_dir}\n"
    )
    (path / "backup.env").write_text(
        "# buckets\n"
        f"{ENV_PREFIX}BACKUP_BUCKET=dumps\n"
        f'{ENV_PREFIX}ARCHIVE_BUCKET="archive"\n'
        f"{ENV_PREFIX}DATA_DIR={data_dir}\n"
    )
    return path


@pytest.fixture
def installed(etc):
    return rebuild.read_installed(etc)


@pytest.fixture
def archive():
    return FakeBucket("archive")


@pytest.fixture
def client(archive):
    return FakeClient(FakeBucket("dumps"), archive)


def systemctl(*units: str, returncode: int = 0):
    """A runner that answers only ``systemctl list-units``."""

    def run(argv, **_kwargs):
        assert argv[:2] == ["systemctl", "list-units"], argv
        out = "".join(f"{unit} loaded active running x\n" for unit in units)
        return subprocess.CompletedProcess(argv, returncode, stdout=out, stderr="boom")

    return run


def _file(root: Path, rel: str, data: bytes, *, age: timedelta = timedelta(days=3)) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    stamp = (NOW - age).timestamp()
    os.utime(path, (stamp, stamp))
    return path


class TestInstalled:
    def test_reads_both_env_files(self, installed, data_dir):
        assert installed.url.database == "wslcb"
        assert installed.url.username == "wslcb"
        assert installed.url.password == PASSWORD
        assert installed.port == 5432
        assert installed.data_dir == data_dir
        assert installed.dump_bucket == "dumps"
        assert installed.archive_bucket == "archive"

    @pytest.mark.parametrize("server", ["localhost", ""])
    def test_no_pg_variable_decides_the_server(self, etc, server):
        """asyncpg reads PGHOST and PGPORT for what the URL leaves out."""
        env = (etc / ".env").read_text().replace("@localhost/", f"@{server}/")
        (etc / ".env").write_text(env)
        url = rebuild.read_installed(etc).url
        assert (url.host, url.port) == ("localhost", 5432)

    def test_its_repr_holds_no_password(self, installed):
        assert PASSWORD not in repr(installed)

    @pytest.mark.parametrize(
        ("url", "why"),
        [
            # Until the switch, the host's own name is still the old VM.
            ("postgresql+asyncpg://wslcb:pw@wslcb-licensing-tracker/wslcb", "localhost"),
            ("postgresql+asyncpg://wslcb:pw@10.0.0.4/wslcb", "localhost"),
            ("postgresql+asyncpg://wslcb@localhost/wslcb", "password"),
            ("postgresql+asyncpg://wslcb:pw@localhost", "database"),
            # The driver takes these over what the URL names.
            ("postgresql+asyncpg://wslcb:pw@localhost/wslcb?host=old-vm", "query"),
            ("postgresql+asyncpg://wslcb:pw@localhost/wslcb?port=5433", "query"),
        ],
    )
    def test_refuses_a_url_it_cant_use(self, etc, url, why):
        text = (etc / ".env").read_text()
        (etc / ".env").write_text(re.sub(r"(DATABASE_URL=).*", lambda m: m[1] + url, text, count=1))
        with pytest.raises(RebuildError, match=why) as caught:
            rebuild.read_installed(etc)
        assert ":pw@" not in str(caught.value)

    @pytest.mark.parametrize("password", ["p@s3cr3t", "p@ss:s3cr3t"])
    def test_a_password_that_breaks_the_url_is_not_printed(self, etc, password):
        """An unescaped ``@`` puts the password's tail in the host or the port."""
        env = (etc / ".env").read_text().replace(f":{PASSWORD}@", f":{password}@")
        (etc / ".env").write_text(env)
        with pytest.raises(RebuildError, match="%40") as caught:
            rebuild.read_installed(etc)
        assert PASSWORD not in str(caught.value)

    @pytest.mark.parametrize("name", ["DATABASE_URL", "DATA_DIR"])
    def test_a_missing_setting_is_named(self, etc, name):
        lines = [ln for ln in (etc / ".env").read_text().splitlines() if name not in ln]
        (etc / ".env").write_text("\n".join(lines))
        with pytest.raises(RebuildError, match=name):
            rebuild.read_installed(etc)


class TestTarget:
    def test_the_default_is_the_installed_one(self, installed, data_dir):
        target = rebuild.resolve_target(installed, port=None, data_dir=None)
        assert target.installed
        assert (target.port, target.data_dir) == (5432, data_dir)

    def test_a_scratch_target_names_both(self, installed, tmp_path):
        """With a port alone, a trial would write into production's data/."""
        scratch = tmp_path / "scratch"
        target = rebuild.resolve_target(installed, port=5433, data_dir=scratch)
        assert not target.installed
        assert target.url.port == 5433
        with pytest.raises(RebuildError, match="--data-dir"):
            rebuild.resolve_target(installed, port=5433, data_dir=None)
        with pytest.raises(RebuildError, match="--port"):
            rebuild.resolve_target(installed, port=None, data_dir=scratch)

    def test_a_relative_data_directory_is_the_callers(self, installed, tmp_path, monkeypatch):
        """The extracts are generated from another working directory."""
        monkeypatch.chdir(tmp_path)
        target = rebuild.resolve_target(installed, port=5433, data_dir=Path("scratch"))
        assert target.data_dir == tmp_path / "scratch"

    def test_a_scratch_target_shares_nothing_with_the_installed_one(
        self, installed, data_dir, tmp_path
    ):
        with pytest.raises(RebuildError, match="installed cluster"):
            rebuild.resolve_target(installed, port=5432, data_dir=tmp_path / "scratch")
        for shared in (data_dir, data_dir / "wslcb", data_dir.parent, data_dir / ".." / "data"):
            with pytest.raises(RebuildError, match="installed data"):
                rebuild.resolve_target(installed, port=5433, data_dir=shared)


class TestObject:
    def test_from_the_moves_variable(self):
        assert rebuild.choose_object(None, f"{UNIT} {KEY}\n") == KEY

    def test_by_hand(self):
        assert rebuild.choose_object(KEY, None) == KEY
        assert rebuild.choose_object(KEY, f"{UNIT} {KEY}") == KEY

    @pytest.mark.parametrize("value", [None, "", " \n"])
    def test_with_neither_it_refuses(self, value):
        """Never the latest: that can be older than the cutover's."""
        with pytest.raises(RebuildError, match="REBUILD_OBJECTS"):
            rebuild.choose_object(None, value)

    @pytest.mark.parametrize(
        "value",
        [
            f"other.service {KEY}",
            f"{UNIT} {KEY}\nother.service app/x.dump",
            f"{UNIT} {KEY}\n{UNIT} {KEY}",
            UNIT,
            f"{UNIT} {KEY} extra",
        ],
    )
    def test_refuses_lines_it_cant_account_for(self, value):
        with pytest.raises(RebuildError):
            rebuild.choose_object(None, value)

    def test_refuses_two_different_answers(self):
        other = KEY.replace("30T", "29T")
        with pytest.raises(RebuildError, match="differs"):
            rebuild.choose_object(other, f"{UNIT} {KEY}")

    @pytest.mark.parametrize("key", ["x.dump", "gs://dumps/" + KEY, f"daily/{HOST}/x.sql"])
    def test_refuses_what_the_backup_never_writes(self, key):
        with pytest.raises(RebuildError, match="not a dump"):
            rebuild.choose_object(key, None)

    def test_the_archive_is_the_same_hosts(self):
        assert rebuild.archive_prefix(KEY) == HOST


class TestUnits:
    @pytest.mark.parametrize(
        "unit",
        [
            "wslcb-licensing-tracker-web.service",
            "wslcb-licensing-tracker-task@scrape.service",
            UNIT,
            # It restarts a stopped web app within 5 minutes.
            "wslcb-licensing-tracker-healthcheck.timer",
            "wslcb-licensing-tracker-scraper.timer",
        ],
    )
    def test_the_restore_refuses_the_installed_target_in_use(self, installed, unit):
        target = rebuild.resolve_target(installed, port=None, data_dir=None)
        with pytest.raises(RebuildError, match=re.escape(unit)):
            rebuild.refuse_running_units(target, runner=systemctl(unit))

    def test_the_drift_check_never_opens_the_database(self, installed):
        target = rebuild.resolve_target(installed, port=None, data_dir=None)
        rebuild.refuse_running_units(
            target, runner=systemctl("wslcb-licensing-tracker-drift.timer")
        )

    def test_a_scratch_target_doesnt_ask(self, installed, tmp_path):
        """The trial runs on the production host, beside the running app."""
        target = rebuild.resolve_target(installed, port=5433, data_dir=tmp_path / "scratch")
        rebuild.refuse_running_units(
            target, runner=systemctl("wslcb-licensing-tracker-web.service")
        )

    def test_systemctl_failing_is_a_refusal(self, installed):
        target = rebuild.resolve_target(installed, port=None, data_dir=None)
        with pytest.raises(RebuildError, match="systemctl"):
            rebuild.refuse_running_units(target, runner=systemctl(returncode=1))

    def test_every_task_timer_stops_the_sync(self):
        """A new timer that starts a task counts as a writer without an edit."""
        starts_a_task = [
            path.name
            for path in sorted((REPO_ROOT / "infra").glob("*.timer"))
            if re.search(r"^Unit=wslcb-licensing-tracker-task@", path.read_text(), re.MULTILINE)
        ]
        assert len(starts_a_task) >= 4
        assert rebuild.active_units(rebuild.NOT_WRITERS, runner=systemctl(*starts_a_task)) == (
            starts_a_task
        )


class TestPassword:
    def test_the_verifier_is_the_one_postgres_makes(self):
        """RFC 7677's example: password ``pencil``, 4096 iterations."""
        import base64

        salt = base64.b64decode("W22ZaJ0SNY7soEsUEjb6gQ==")
        assert rebuild.scram_verifier("pencil", salt=salt) == (
            "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$"
            "WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:"
            "wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU="
        )

    def test_a_password_that_needs_normalizing_is_refused(self):
        with pytest.raises(RebuildError, match="ASCII"):
            rebuild.scram_verifier("p\u00e4ss")

    def test_it_reaches_neither_argv_nor_the_script(self, installed):
        calls = []

        def run(argv, **kwargs):
            calls.append((argv, kwargs))
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

        target = rebuild.resolve_target(installed, port=None, data_dir=None)
        rebuild.ensure_roles(target, run_as="postgres", runner=run)
        assert calls
        assert PASSWORD not in repr(calls)


class TestRestoreFiles:
    def test_writes_as_the_data_directorys_owner(self, client, archive, data_dir):
        archive.put(f"{HOST}/wslcb/licensinginfo/2026/a.html.gz", b"a")
        result = rebuild.restore_files(client, "archive", HOST, data_dir)
        assert (result.written, result.present, result.failures) == (1, 0, [])
        path = data_dir / "wslcb/licensinginfo/2026/a.html.gz"
        assert path.read_bytes() == b"a"
        assert stat.S_IMODE(path.stat().st_mode) == 0o644
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o755
        assert path.stat().st_uid == data_dir.stat().st_uid
        assert sorted(p.name for p in data_dir.iterdir()) == ["wslcb"]  # no staging left

    def test_again_keeps_what_is_there(self, client, archive, data_dir):
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        rebuild.restore_files(client, "archive", HOST, data_dir)
        archive.put(f"{HOST}/remediation-backups/b", b"b")
        result = rebuild.restore_files(client, "archive", HOST, data_dir)
        assert (result.written, result.present, result.failures) == (1, 1, [])

    def test_a_different_file_is_a_failure_never_an_overwrite(self, client, archive, data_dir):
        archive.put(f"{HOST}/remediation-backups/a", b"archived")
        archive.put(f"{HOST}/remediation-backups/b", b"b")
        _file(data_dir, "remediation-backups/a", b"local")
        result = rebuild.restore_files(client, "archive", HOST, data_dir)
        assert result.written == 1  # one bad file doesn't stop the rest
        assert len(result.failures) == 1
        assert "remediation-backups/a" in result.failures[0]
        assert (data_dir / "remediation-backups/a").read_bytes() == b"local"

    def test_a_file_since_compressed_is_there(self, client, archive, data_dir):
        """The bucket keeps ``x.html`` after ``compress-snapshots`` made ``x.html.gz``."""
        archive.put(f"{HOST}/wslcb/licensinginfo/x.html", b"page")
        archive.put(f"{HOST}/wslcb/licensinginfo/x.html.gz", gzip.compress(b"page"))
        result = rebuild.restore_files(client, "archive", HOST, data_dir)
        assert (result.written, result.present, result.failures) == (1, 1, [])
        assert not (data_dir / "wslcb/licensinginfo/x.html").exists()

    def test_a_killed_download_leaves_nothing_at_the_final_name(
        self, client, archive, data_dir, monkeypatch
    ):
        from gcs_fakes import FakeBlob

        archive.put(f"{HOST}/remediation-backups/a", b"whole")

        def cut(_self, handle, timeout=None):
            handle.write(b"wh")
            raise KeyboardInterrupt

        with monkeypatch.context() as patched:
            patched.setattr(FakeBlob, "download_to_file", cut)
            with pytest.raises(KeyboardInterrupt):
                rebuild.restore_files(client, "archive", HOST, data_dir)
        assert not (data_dir / "remediation-backups/a").exists()
        assert rebuild.restore_files(client, "archive", HOST, data_dir).failures == []
        assert (data_dir / "remediation-backups/a").read_bytes() == b"whole"

    def test_bytes_that_arrive_wrong_are_not_installed(
        self, client, archive, data_dir, monkeypatch
    ):
        from gcs_fakes import FakeBlob

        archive.put(f"{HOST}/remediation-backups/a", b"whole")

        def short(_self, handle, timeout=None):
            handle.write(b"wh")

        monkeypatch.setattr(FakeBlob, "download_to_file", short)
        result = rebuild.restore_files(client, "archive", HOST, data_dir)
        assert "md5" in result.failures[0]
        assert not (data_dir / "remediation-backups/a").exists()

    def test_refuses_a_key_escaping_the_directory(self, client, archive, data_dir):
        archive.put(f"{HOST}/../../evil", b"x")
        with pytest.raises(RebuildError, match="escapes"):
            rebuild.restore_files(client, "archive", HOST, data_dir)

    def test_an_empty_archive_is_the_wrong_host(self, client, data_dir):
        with pytest.raises(RebuildError, match="no files"):
            rebuild.restore_files(client, "archive", "nobody", data_dir)

    def test_the_data_directory_has_to_exist(self, client, archive, tmp_path):
        """Its owner is who the files are for."""
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        with pytest.raises(RebuildError, match="doesn't exist"):
            rebuild.restore_files(client, "archive", HOST, tmp_path / "nope")

    def test_the_data_directory_cant_be_roots(self, client, archive):
        """The files would be root's too, and the app couldn't write beside them."""
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        with pytest.raises(RebuildError, match="owned by root"):
            rebuild.restore_files(client, "archive", HOST, Path("/usr"))


class TestOneAtATime:
    def test_refuses_while_another_restore_runs(self, installed, client, tmp_path):
        """While files download, neither has a connection for the guard to see."""

        def quiet(argv, **_kwargs):
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

        scratch = tmp_path / "scratch"
        scratch.mkdir()
        target = rebuild.resolve_target(installed, port=5433, data_dir=scratch)
        with (
            rebuild.only_run(scratch),
            pytest.raises(RebuildError, match="another rebuild-restore"),
        ):
            rebuild.restore(target, key=KEY, client=client, run_as=None, runner=quiet)
        with rebuild.only_run(scratch):
            pass  # let go of, with nothing left behind
        assert list(scratch.iterdir()) == []


class TestSync:
    @pytest.fixture
    def nightly(self, client, data_dir):
        """The nightly's own mirror pass over the same tree."""
        from wslcb_licensing_tracker.backup import mirror_archive

        return lambda: mirror_archive(
            bucket="archive",
            prefix=HOST,
            client=client,
            data_dir=data_dir,
            host=HOST,
            now=lambda: NOW,
        )

    def _sync(self, installed, client, *units):
        return rebuild.sync(
            installed, client=client, host=HOST, runner=systemctl(*units), now=lambda: NOW
        )

    def test_ships_a_file_changed_a_minute_ago_and_the_nightly_doesnt(
        self, installed, client, archive, data_dir, nightly
    ):
        _file(data_dir, "wslcb/licensinginfo/2026/old.html.gz", b"old")
        _file(data_dir, "wslcb/licensinginfo/2026/new.html.gz", b"new", age=timedelta(minutes=1))
        _file(data_dir, "remediation-backups/381/log", b"log", age=timedelta(minutes=1))
        assert nightly().unsettled == 2
        assert sorted(archive.objects) == [f"{HOST}/wslcb/licensinginfo/2026/old.html.gz"]
        result = self._sync(installed, client)
        assert (result.uploaded, result.verified) == (2, 3)
        assert archive.objects[f"{HOST}/wslcb/licensinginfo/2026/new.html.gz"] == b"new"
        assert archive.objects[f"{HOST}/remediation-backups/381/log"] == b"log"
        assert nightly().unsettled == 2  # and the nightly's rule is as it was

    def test_can_run_again(self, installed, client, data_dir):
        _file(data_dir, "remediation-backups/a", b"a")
        self._sync(installed, client)
        assert self._sync(installed, client).uploaded == 0

    def test_a_file_the_archive_holds_differently_is_left_behind(
        self, installed, client, archive, data_dir
    ):
        archive.put(f"{HOST}/remediation-backups/a", b"")
        _file(data_dir, "remediation-backups/a", b"a")
        with pytest.raises(RebuildError, match="remediation-backups/a differs"):
            self._sync(installed, client)

    def test_an_upload_that_fails_is_left_behind(self, installed, client, archive, data_dir):
        _file(data_dir, "remediation-backups/a", b"a")
        archive.fail_uploads = RuntimeError("no route")
        with pytest.raises(RebuildError, match="no route"):
            self._sync(installed, client)

    def test_a_link_is_left_behind(self, installed, client, data_dir):
        """The archive never ships one; here that can't pass in silence."""
        _file(data_dir, "remediation-backups/a", b"a")
        (data_dir / "remediation-backups/link").symlink_to(data_dir / "remediation-backups/a")
        with pytest.raises(RebuildError, match="remediation-backups/link"):
            self._sync(installed, client)

    def test_a_file_that_appears_meanwhile_means_something_still_writes(
        self, installed, client, data_dir, monkeypatch
    ):
        _file(data_dir, "remediation-backups/a", b"a")
        real = rebuild.mirror_archive

        def then_one_more(**kwargs):
            result = real(**kwargs)
            _file(data_dir, "remediation-backups/late", b"late")
            return result

        monkeypatch.setattr(rebuild, "mirror_archive", then_one_more)
        with pytest.raises(RebuildError, match="still writing"):
            self._sync(installed, client)

    def test_nothing_to_ship_is_the_wrong_directory(self, installed, client):
        with pytest.raises(RebuildError, match="no files"):
            self._sync(installed, client)

    @pytest.mark.parametrize("unit", ["task@scrape.service", "scraper.timer"])
    def test_refuses_while_a_writer_runs(self, installed, client, archive, data_dir, unit):
        """The archive never overwrites: a file shipped half-written stays so."""
        _file(data_dir, "remediation-backups/a", b"a")
        with pytest.raises(RebuildError, match=re.escape(unit)):
            self._sync(installed, client, f"wslcb-licensing-tracker-{unit}")
        assert archive.objects == {}

    def test_the_backups_timer_stays_on_until_the_last_backup(self, installed, client, data_dir):
        _file(data_dir, "remediation-backups/a", b"a")
        self._sync(installed, client, "wslcb-licensing-tracker-backup.timer")

    def test_names_what_no_backup_takes(self, installed, client, archive, data_dir):
        _file(data_dir, "remediation-backups/a", b"a")
        _file(data_dir, "notes.md", b"notes")
        _file(data_dir, "wslcb/licensinginfo-replay/x/1.html.gz", b"derived")
        assert self._sync(installed, client).out_of_scope == ["notes.md"]
        assert sorted(archive.objects) == [f"{HOST}/remediation-backups/a"]


class TestFileProblems:
    """The half of the check that reads the disk."""

    def test_sound(self, client, archive, data_dir):
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        _file(data_dir, "remediation-backups/a", b"a")
        _file(data_dir, "remediation-backups/newer", b"written since")
        assert rebuild.archive_problems(client, "archive", HOST, data_dir) == []

    def test_a_shipped_file_that_didnt_arrive(self, client, archive, data_dir):
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        (problem,) = rebuild.archive_problems(client, "archive", HOST, data_dir)
        assert "1 of 1" in problem
        assert "remediation-backups/a" in problem

    def test_a_file_that_arrived_different(self, client, archive, data_dir):
        archive.put(f"{HOST}/remediation-backups/a", b"a")
        _file(data_dir, "remediation-backups/a", b"b")
        (problem,) = rebuild.archive_problems(client, "archive", HOST, data_dir)
        assert "remediation-backups/a" in problem

    def test_compressed_after_the_restore_still_counts(self, client, archive, data_dir):
        archive.put(f"{HOST}/wslcb/licensinginfo/x.html", b"page")
        _file(data_dir, "wslcb/licensinginfo/x.html.gz", gzip.compress(b"page"))
        assert rebuild.archive_problems(client, "archive", HOST, data_dir) == []

    def test_an_empty_listing_proves_nothing(self, client, data_dir):
        (problem,) = rebuild.archive_problems(client, "archive", "nobody", data_dir)
        assert "no files" in problem

    def test_a_source_row_without_its_file(self, data_dir):
        _file(data_dir, "wslcb/a.html.gz", b"")
        paths = ["wslcb/a.html", "wslcb/licensinginfo-replay/b.html.gz"]
        assert rebuild.missing_files(paths, data_dir) == ["wslcb/licensinginfo-replay/b.html.gz"]


class TestExtracts:
    def test_runs_as_the_data_directorys_owner_with_the_url_by_env(self, installed, tmp_path):
        """The generator writes files, so root would leave them unwritable by the app."""
        calls = []

        def run(argv, **kwargs):
            calls.append((argv, kwargs["env"]))
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

        scratch = tmp_path / "scratch"
        scratch.mkdir()
        target = rebuild.resolve_target(installed, port=5433, data_dir=scratch)
        rebuild.regenerate_extracts(target, runner=run, euid=0)
        ((argv, env),) = calls
        assert argv[0] == "setpriv"
        assert f"--reuid={scratch.stat().st_uid}" in argv
        assert argv[-2:] == ["ingest", "generate-replay-extracts"]
        assert PASSWORD not in " ".join(argv)
        assert env[f"{ENV_PREFIX}DATABASE_URL"].endswith(f":{PASSWORD}@localhost:5433/wslcb")
        assert env[f"{ENV_PREFIX}DATA_DIR"] == str(scratch)
