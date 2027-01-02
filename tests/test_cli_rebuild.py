"""Tests for ``wslcb ops rebuild-restore | rebuild-sync | rebuild-check`` (#381)."""

import click
import pytest
from click.testing import CliRunner
from test_rebuild import HOST, KEY, PASSWORD, UNIT, data_dir, etc  # noqa: F401 — fixtures

from wslcb_licensing_tracker import config, rebuild
from wslcb_licensing_tracker.cli import main


@pytest.fixture(autouse=True)
def _root(monkeypatch):
    monkeypatch.setattr("wslcb_licensing_tracker.cli.os.geteuid", lambda: 0)
    monkeypatch.setattr(rebuild.Installed, "client", lambda _self: "client")
    monkeypatch.delenv(rebuild.OBJECTS_ENV, raising=False)


@pytest.fixture
def restore(monkeypatch):
    """Record what :func:`rebuild.restore` is asked for."""
    calls = []
    monkeypatch.setattr(rebuild, "restore", lambda target, **kw: calls.append((target, kw)))
    return calls


def _invoke(etc, *argv):  # noqa: F811 — the fixture's value
    return CliRunner().invoke(main, ["ops", *argv, "--etc", str(etc)])


@pytest.mark.parametrize("command", ["rebuild-restore", "rebuild-sync", "rebuild-check"])
def test_without_etc_no_test_reaches_the_hosts_own(command):
    """The default is ``config.ETC_DIR`` when run, which ``conftest`` moves (#389)."""
    ops = main.commands["ops"].commands[command]
    (option,) = [param for param in ops.params if param.name == "etc"]
    assert option.get_default(click.Context(ops)) == config.ETC_DIR


class TestRestore:
    def test_a_moves_object_comes_by_env(self, etc, restore, monkeypatch):  # noqa: F811
        monkeypatch.setenv(rebuild.OBJECTS_ENV, f"{UNIT} {KEY}\n")
        result = _invoke(etc, "rebuild-restore")
        assert result.exit_code == 0, result.output
        ((target, kwargs),) = restore
        assert target.installed
        assert kwargs["key"] == KEY

    def test_with_no_object_it_refuses(self, etc, restore):  # noqa: F811
        result = _invoke(etc, "rebuild-restore")
        assert result.exit_code == 1
        assert "--preserve-env=REBUILD_OBJECTS" in result.output
        assert restore == []

    def test_a_scratch_target(self, etc, restore, tmp_path):  # noqa: F811
        scratch = tmp_path / "scratch"
        argv = ["--object", KEY, "--port", "5433", "--data-dir", str(scratch)]
        result = _invoke(etc, "rebuild-restore", *argv)
        assert result.exit_code == 0, result.output
        ((target, _),) = restore
        assert (target.installed, target.port, target.data_dir) == (False, 5433, scratch)

    def test_a_failure_is_one_sentence(self, etc, monkeypatch):  # noqa: F811
        def boom(_target, **_kwargs):
            raise rebuild.RebuildError("2 other connection(s)")

        monkeypatch.setattr(rebuild, "restore", boom)
        result = _invoke(etc, "rebuild-restore", "--object", KEY)
        assert result.exit_code == 1
        assert "rebuild-restore failed: 2 other connection(s)" in result.output
        assert isinstance(result.exception, SystemExit)
        assert PASSWORD not in result.output

    @pytest.mark.parametrize("command", ["rebuild-restore", "rebuild-sync", "rebuild-check"])
    def test_only_root(self, etc, restore, monkeypatch, command):  # noqa: F811
        monkeypatch.setattr("wslcb_licensing_tracker.cli.os.geteuid", lambda: 1000)
        argv = ["--prefix", HOST] if command == "rebuild-check" else []
        result = _invoke(etc, command, *argv)
        assert result.exit_code == 1
        assert "sudo" in result.output
        assert restore == []


class TestSync:
    def test_reports_what_no_backup_takes(self, etc, monkeypatch):  # noqa: F811
        monkeypatch.setattr(
            rebuild, "sync", lambda *_a, **_k: rebuild.SyncResult(2, 5076, ["notes.md"])
        )
        result = _invoke(etc, "rebuild-sync")
        assert result.exit_code == 0, result.output
        assert "shipped 2 file(s); all 5076 are in the archive" in result.output
        assert "in no backup: notes.md" in result.output

    def test_a_file_left_behind_is_exit_1(self, etc, monkeypatch):  # noqa: F811
        def left(*_args, **_kwargs):
            raise rebuild.RebuildError("1 file(s) left behind: x")

        monkeypatch.setattr(rebuild, "sync", left)
        result = _invoke(etc, "rebuild-sync")
        assert result.exit_code == 1
        assert "left behind: x" in result.output


class TestCheck:
    def test_sound_is_exit_0(self, etc, monkeypatch):  # noqa: F811
        monkeypatch.setattr(rebuild, "check", lambda *_a, **_k: [])
        result = _invoke(etc, "rebuild-check", "--prefix", HOST)
        assert result.exit_code == 0, result.output
        assert "sound: wslcb on port 5432" in result.output

    def test_every_problem_is_named_and_exit_1(self, etc, monkeypatch):  # noqa: F811
        monkeypatch.setattr(rebuild, "check", lambda *_a, **_k: ["one", "two"])
        result = _invoke(etc, "rebuild-check", "--prefix", HOST)
        assert result.exit_code == 1
        assert "one\ntwo" in result.output
        assert "sound" not in result.output

    def test_it_says_whose_files(self, etc):  # noqa: F811
        """Never this host's name by default: in the rehearsal that's ``<name>-next``."""
        assert _invoke(etc, "rebuild-check").exit_code == 2
