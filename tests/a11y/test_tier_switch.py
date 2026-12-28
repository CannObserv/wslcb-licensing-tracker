"""Asked for, the interaction tier runs or fails; otherwise it skips (#357).

A skip exits 0, so ``A11Y_TIERS=browser`` with no database used to look like a
pass. ``test_a11y_axe.py``, the skill's own file, already fails there (#888).
Each run here is a child pytest with a stand-in ``playwright`` and no database.
"""

import os
import subprocess
from pathlib import Path

import pytest

from tests import child_pytest
from wslcb_licensing_tracker.config import REQUIRE_PG_TESTS_ENV, TEST_DATABASE_URL_ENV

CANT_RUN = "the browser tier was asked for, and can't run: "


def _run(tmp_path: Path, tiers: str, playwright: str = "") -> subprocess.CompletedProcess[str]:
    package = tmp_path / "playwright"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "sync_api.py").write_text(playwright)
    env = child_pytest.child_env()
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), env["PYTHONPATH"]])
    env["A11Y_TIERS"] = tiers
    for name in (TEST_DATABASE_URL_ENV, REQUIRE_PG_TESTS_ENV):
        env.pop(name, None)
    args = ["-q", "--no-cov", "-p", "no:cacheprovider", "tests/a11y/test_opened_states.py"]
    return child_pytest.run(args, env=env)


@pytest.mark.parametrize("tiers", ["browser", "render, browser"])
def test_asked_for_without_a_database_it_fails(tmp_path, tiers):
    proc = _run(tmp_path, tiers)
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert f"{CANT_RUN}{TEST_DATABASE_URL_ENV} not set" in proc.stdout
    assert "skipped" not in proc.stdout.splitlines()[-1]


def test_asked_for_without_playwright_it_fails(tmp_path):
    proc = _run(tmp_path, "browser", "raise ModuleNotFoundError('no playwright here')")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert f"{CANT_RUN}no playwright here" in proc.stdout


def test_not_asked_for_it_skips(tmp_path):
    proc = _run(tmp_path, "")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert " skipped in " in proc.stdout.splitlines()[-1]
