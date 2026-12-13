"""The skip pin: ``--expect-skips FILE`` fails a run whose skipped tests drift (#287).

CI's runner can't reach the host, so it skips what only the VM covers. The
pytest step passes ``--expect-skips tests/ci/runner_skips.txt``: the run fails
unless the skipped node IDs are exactly the file's, so a new skip can't slip in
as green, and a pinned test that now runs (or was renamed) is named too. Local
runs leave the option off. Meant for a whole-suite run: ``-k`` or a path
argument leaves pinned tests unrun, which reads as a drift.

A pytest plugin: ``conftest.py`` imports the hooks into its namespace, and
``tests/ci/test_runner_skips.py`` loads it alone with ``-p tests._skip_pin``.
"""

from pathlib import Path

import pytest

_SKIPPED: set[str] = set()


def read_skip_pin(path: Path) -> set[str]:
    """The node IDs in ``path``: one per line; blank lines and whole-line ``#`` comments ignored."""
    lines = path.read_text(encoding="utf-8").splitlines()
    return {line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")}


def skip_pin_diff(expected: set[str], skipped: set[str]) -> tuple[list[str], list[str]]:
    """``(skipped but not pinned, pinned but not skipped)``, each sorted."""
    return sorted(skipped - expected), sorted(expected - skipped)


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--expect-skips",
        metavar="FILE",
        default=None,
        help="fail unless the skipped tests are exactly FILE's node IDs (CI's runner pin, #287)",
    )


def pytest_configure(config: pytest.Config) -> None:
    path = config.getoption("expect_skips", None)
    if path and not Path(path).is_file():
        msg = f"--expect-skips: no such file: {path}"
        raise pytest.UsageError(msg)


def pytest_collectreport(report: pytest.CollectReport) -> None:
    if report.skipped:
        _SKIPPED.add(report.nodeid)


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    if report.skipped and not hasattr(report, "wasxfail"):
        _SKIPPED.add(report.nodeid)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    path = session.config.getoption("expect_skips", None)
    if not path:
        return
    unexpected, missing = skip_pin_diff(read_skip_pin(Path(path)), _SKIPPED)
    if not (unexpected or missing):
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    lines = [f"skip pin {path} does not match this run:"]
    lines += [f"  skipped, not in the pin: {nodeid}" for nodeid in unexpected]
    lines += [f"  pinned, but not skipped: {nodeid}" for nodeid in missing]
    for line in lines:
        if reporter is not None:
            reporter.write_line(line, red=True)
        else:
            print(line)  # noqa: T201 - no terminal reporter (-p no:terminal)
    if session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
