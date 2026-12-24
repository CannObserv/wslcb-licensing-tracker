"""The drift check counts what a release runs but no unit names (#297).

``test_deploy_drift.py``, the skill's, reads the units: the modules, scripts and
unit files they name must count. The templates, the static files and the
migrations are read by the app and the deploy, so no unit names them, and one
missing from ``runtime_paths`` would let a merge there wait undeployed forever.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load():
    spec = importlib.util.spec_from_file_location(
        "deploy_drift_paths", ROOT / "scripts" / "deploy_drift.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # a dataclass looks its module up
    spec.loader.exec_module(module)
    return module


CONFIG = _load().load_config(ROOT / "pyproject.toml")


def _files(top: str) -> list[str]:
    path = ROOT / top
    found = [path] if path.is_file() else [p for p in path.rglob("*") if p.is_file()]
    return sorted(p.relative_to(ROOT).as_posix() for p in found if "__pycache__" not in p.parts)


@pytest.mark.parametrize("top", ["src", "templates", "static", "alembic", "alembic.ini"])
def test_every_file_a_release_runs_counts(top):
    files = _files(top)
    assert files, f"{top} holds no file: the guard would pass over nothing"
    assert [f for f in files if not CONFIG.counts(f)] == []


@pytest.mark.parametrize(
    "path",
    ["docs/MONITORING.md", "tests/test_app.py", ".skills/context-metrics.jsonl", "README.md"],
)
def test_a_path_production_never_runs_does_not_count(path):
    """Counting these would page for a docs merge or the weekly context PR."""
    assert not CONFIG.counts(path)


def test_the_monitor_is_set():
    """Without it the check runs, sends nothing and says so only in the journal."""
    assert CONFIG.monitor == "01MAMWX1D9WBN0ZHSCNGC3AWMX"
