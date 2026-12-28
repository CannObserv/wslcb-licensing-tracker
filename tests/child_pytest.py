"""Run pytest from a test, in a child process that inherits none of the parent's state."""

import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
# The child sees none of the parent's pytest, git or coverage state: pytest-cov
# exports COV_CORE_* to subprocesses, and a child that starts coverage writes
# statement-only data the parent's branch data can't combine with.
_INHERITED = ("PYTEST_", "GIT_", "COV_CORE_", "COVERAGE_")


def child_env() -> dict[str, str]:
    """This process's environment, cleaned, with the repo importable."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(_INHERITED)}
    env["PYTHONPATH"] = str(REPO)
    return env


def run(
    args: list[str], *, cwd: Path = REPO, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """``python -m pytest *args``, its output captured as text; never raises on failure."""
    return subprocess.run(  # noqa: S603 - this interpreter, the caller's own arguments
        [sys.executable, "-m", "pytest", *args],
        cwd=cwd,
        env=child_env() if env is None else env,
        capture_output=True,
        text=True,
        check=False,
    )
