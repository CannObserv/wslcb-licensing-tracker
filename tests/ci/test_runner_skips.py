"""The runner's skip pin (#287): ``--expect-skips FILE`` fails a run whose skips drift.

A runner can't reach the host (``/etc``, systemd, the production venv), so CI
skips what only the VM covers. A new skip there would read green, so the CI
pytest step passes ``--expect-skips tests/ci/runner_skips.txt`` and the run
fails unless the skipped node IDs are exactly the file's, in either direction:
a new skip, or a pinned test that now runs or was renamed.

The plugin lives in ``tests/_skip_pin.py`` and reaches the suite through
``conftest.py``. These tests run it in a child pytest against a scratch suite.
"""

import re
import subprocess
from pathlib import Path

import pytest
import yaml

from tests import child_pytest
from tests._skip_pin import read_skip_pin, skip_pin_diff

REPO = Path(__file__).resolve().parents[2]
PIN = REPO / "tests" / "ci" / "runner_skips.txt"

SUITE = """
import pytest

def test_runs():
    pass

def test_skips():
    pytest.skip("only on the host")

@pytest.mark.parametrize("n", [1, 2])
def test_param(n):
    if n == 2:
        pytest.skip("two")

@pytest.mark.xfail(reason="known")
def test_xfails():
    raise AssertionError
"""
SKIPPED = ["test_suite.py::test_skips", "test_suite.py::test_param[2]"]


CHILD = ["-p", "tests._skip_pin", "-p", "no:cov"]


def _run(tmp_path: Path, pin: str | None) -> subprocess.CompletedProcess:
    (tmp_path / "test_suite.py").write_text(SUITE)
    args = [*CHILD, "-p", "no:cacheprovider"]
    args += ["-q", "-o", "addopts=", "-o", "filterwarnings=", "--rootdir", str(tmp_path)]
    if pin is not None:
        (tmp_path / "pin.txt").write_text(pin)
        args += ["--expect-skips", str(tmp_path / "pin.txt")]
    return child_pytest.run([*args, "test_suite.py"], cwd=tmp_path)


def test_a_matching_pin_passes(tmp_path: Path) -> None:
    pin = "# a comment\n\n" + "\n".join(reversed(SKIPPED)) + "\n"
    proc = _run(tmp_path, pin)
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_without_the_option_nothing_is_checked(tmp_path: Path) -> None:
    proc = _run(tmp_path, None)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "skip pin" not in proc.stdout


def test_a_new_skip_fails_the_run_by_name(tmp_path: Path) -> None:
    proc = _run(tmp_path, SKIPPED[0] + "\n")
    assert proc.returncode == 1, proc.stdout
    assert "skipped, not in the pin: test_suite.py::test_param[2]" in proc.stdout


def test_a_pinned_test_that_ran_fails_the_run_by_name(tmp_path: Path) -> None:
    proc = _run(tmp_path, "\n".join([*SKIPPED, "test_suite.py::test_runs"]))
    assert proc.returncode == 1, proc.stdout
    assert "pinned, but not skipped: test_suite.py::test_runs" in proc.stdout


def test_a_missing_pin_file_is_an_error(tmp_path: Path) -> None:
    (tmp_path / "test_suite.py").write_text(SUITE)
    args = [*CHILD, "-p", "no:cacheprovider", "-o", "addopts=", "-q"]
    args += ["--expect-skips", str(tmp_path / "absent.txt"), "test_suite.py"]
    proc = child_pytest.run(args, cwd=tmp_path)
    assert proc.returncode != 0
    assert "absent.txt" in proc.stdout + proc.stderr


def test_read_skip_pin_drops_comments_and_blanks(tmp_path: Path) -> None:
    pin = tmp_path / "p.txt"
    pin.write_text("# why\n  a::b  \n\n# more\nc::d[x y]\n")
    assert read_skip_pin(pin) == {"a::b", "c::d[x y]"}


def test_skip_pin_diff_is_both_directions() -> None:
    assert skip_pin_diff({"a", "b"}, {"b", "c"}) == (["c"], ["a"])


def test_the_pin_file_is_well_formed() -> None:
    """Every entry is a node ID under tests/, none twice, each group has a reason."""
    lines = PIN.read_text(encoding="utf-8").splitlines()
    entries = [line.strip() for line in lines if line.strip() and not line.startswith("#")]
    assert len(entries) == len(set(entries)), "an entry is pinned twice"
    for entry in entries:
        assert entry.startswith("tests/") and "::" in entry, entry
        assert (REPO / entry.split("::")[0]).is_file(), f"{entry}: no such file"
    assert lines[0].startswith("#"), "the file opens with what it is"


@pytest.mark.parametrize("entry", sorted(read_skip_pin(PIN)))
def test_every_pinned_test_exists(entry: str) -> None:
    """A renamed test would leave a stale pin that only the runner notices."""
    path, _, name = entry.partition("::")
    function = name.split("[")[0].split("::")[-1]
    assert f"def {function}(" in (REPO / path).read_text(encoding="utf-8"), entry


def test_every_unit_has_its_installed_copy_skip_pinned():
    """A new unit skips one more test on a runner (#297). An attested PR never runs
    the suite there, so without this an unpinned unit first fails on main."""
    prefix = "tests/deploy/test_deploy_units.py::test_the_installed_unit_is_the_live_releases["
    pinned = {n.removeprefix(prefix)[:-1] for n in read_skip_pin(PIN) if n.startswith(prefix)}
    units = {
        p.name
        for p in (REPO / "infra").iterdir()
        if p.is_file() and p.suffix in {".service", ".timer"}
    }
    assert pinned == units


def test_every_browser_test_is_pinned():
    """`test` has no browser, so it skips each of these (#357). An attested PR never
    runs the suite there, so without this an unpinned one first fails on main.
    Collecting them needs neither a browser nor a database."""
    reads_the_switch = re.compile(r"""(environ\.get\(|environ\[|getenv\()\s*["']A11Y_TIERS["']""")
    tier = sorted(
        str(p.relative_to(REPO))
        for p in (REPO / "tests").rglob("test_*.py")
        if reads_the_switch.search(p.read_text(encoding="utf-8"))
    )
    workflow = (REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    steps = yaml.safe_load(workflow)["jobs"]["browser"]["steps"]
    ran = {word for step in steps for word in str(step.get("run", "")).split()}
    assert tier, "no test file reads A11Y_TIERS"
    assert not [f for f in tier if f not in ran], "CI's `browser` job must run it"
    proc = child_pytest.run(["--collect-only", "-q", "--no-cov", "-p", "no:cacheprovider", *tier])
    assert proc.returncode == 0, proc.stdout + proc.stderr
    collected = {line for line in proc.stdout.splitlines() if line.startswith("tests/")}
    pinned = {n for n in read_skip_pin(PIN) if n.split("::")[0] in tier}
    unpinned, stale = skip_pin_diff(pinned, collected)
    assert not unpinned, "add to tests/ci/runner_skips.txt:\n" + "\n".join(unpinned)
    assert not stale, "remove from tests/ci/runner_skips.txt:\n" + "\n".join(stale)
