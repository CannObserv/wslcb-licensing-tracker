"""What browser.yml runs, and when (#360): only for a UI change, or on demand.

- Triggers: a PR that touches a path in ``UI``, and a manual run. Never a push
  to main, never a schedule: the operator's call (2026-12-28), to save CI time.
- Its own workflow, not a skipped job in ci.yml: scripts/deploy.sh refuses a
  run with a skipped job in it, and reads ci.yml's runs alone.
- ``browser`` runs axe and the interaction tests in Chromium (#306), attested
  or not: the local gate has no browser.

What every workflow must hold (timeouts, permissions, the uv lock, images, SHA
pins) is in test_gate_workflow.py and test_ci_test_job.py, for both files.
"""

import re
import subprocess
from pathlib import Path

import pytest
import yaml

from . import test_ci_test_job as ci_yml
from .test_ci_test_job import LOG_IF, PREFIX, PYTHON, RUNNER, _postgres_step, _runs, _steps, _uses

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "browser.yml"
# What the pages are made of, and what checks them. docs/ACCESSIBILITY.md says
# what this misses: a page changed through Python or a dependency.
UI = [
    "templates/**",
    "static/**",
    "tailwind.config.js",
    "tests/a11y/**",
    ".github/workflows/browser.yml",
]
AXE = (
    "uv run --group browser pytest -rs --no-cov --expect-skips tests/ci/no_skips.txt "
    "tests/a11y/test_a11y_axe.py tests/a11y/test_opened_states.py"
)
READS_THE_SWITCH = re.compile(r"""(environ\.get\(|environ\[|getenv\()\s*["']A11Y_TIERS["']""")


@pytest.fixture(scope="module")
def workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def ci() -> dict:
    return yaml.safe_load(ci_yml.WORKFLOW.read_text(encoding="utf-8"))


def _matches(pattern: str, path: str) -> bool:
    """The two forms the list uses: a tree (``dir/**``) and one exact file."""
    if pattern.endswith("/**"):
        return path.startswith(pattern.removesuffix("**"))
    return path == pattern


def browser_tests() -> list[str]:
    """Every test file that needs a browser: it reads A11Y_TIERS itself."""
    return sorted(
        str(p.relative_to(REPO))
        for p in (REPO / "tests").rglob("test_*.py")
        if READS_THE_SWITCH.search(p.read_text(encoding="utf-8"))
    )


def test_it_runs_for_a_ui_change_or_on_demand_only(workflow: dict) -> None:
    on = workflow[True]  # YAML 1.1 reads the bare key `on` as a boolean
    assert set(on) == {"pull_request", "workflow_dispatch"}
    assert on["pull_request"] == {"branches": ["main"], "paths": UI}


@pytest.mark.parametrize("pattern", UI)
def test_every_path_is_one_git_tracks(pattern: str) -> None:
    """A renamed directory would leave an entry that never matches: no browser
    would start, and nothing would say so."""
    assert "*" not in pattern.removesuffix("/**"), "a form _matches doesn't read"
    tracked = subprocess.run(
        ["git", "ls-files"],  # noqa: S607
        cwd=REPO,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    assert [f for f in tracked if _matches(pattern, f)]


def test_a_change_to_any_browser_test_starts_it() -> None:
    tier = browser_tests()
    assert tier, "no test file reads A11Y_TIERS"
    assert not [f for f in tier if not any(_matches(p, f) for p in UI)]


def test_a_newer_push_cancels_its_prs_older_run(workflow: dict) -> None:
    """The group names the workflow, so it never cancels one of ci.yml's runs."""
    assert workflow["concurrency"] == {
        "group": "${{ github.workflow }}-${{ github.head_ref || github.ref }}",
        "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
    }


def test_it_is_one_job_named_browser(workflow: dict, ci: dict) -> None:
    assert set(workflow["jobs"]) == {"browser"}
    assert "browser" not in ci["jobs"]
    assert workflow["name"] != ci["name"]
    job = workflow["jobs"]["browser"]
    assert not {"if", "needs", "name"} & set(job)
    assert job["runs-on"] == RUNNER
    (setup,) = _uses(workflow, "browser", "astral-sh/setup-uv")
    assert setup["with"]["python-version"] == PYTHON


def test_it_runs_axe_and_may_not_skip(workflow: dict) -> None:
    """Every way the tier can skip (no switch, no Playwright, no database) is a
    failure here: nothing else runs it (#306)."""
    env = workflow["jobs"]["browser"]["env"]
    # Whole, so an unprefixed name the app never reads can't creep in (#204).
    names = {"A11Y_TIERS", f"{PREFIX}REQUIRE_PG_TESTS", f"{PREFIX}TEST_DATABASE_URL"}
    assert set(env) == names
    assert env["A11Y_TIERS"] == "browser"
    assert str(env[f"{PREFIX}REQUIRE_PG_TESTS"]) == "1"
    runs = _runs(workflow, "browser")
    # No --with-deps: it runs apt-get, and a slow mirror nearly timed the job out (#342).
    install = "uv run --group browser playwright install --only-shell chromium"
    assert runs[-2:] == [AXE, "docker logs postgres"]
    assert runs.index("uv sync --dev --group browser") < runs.index(install) < runs.index(AXE)
    pin = (REPO / "tests/ci/no_skips.txt").read_text(encoding="utf-8").splitlines()
    assert not [line for line in pin if line.strip() and not line.startswith("#")]


def test_it_has_tests_postgres(workflow: dict, ci: dict) -> None:
    assert _postgres_step(workflow, "browser")[1] == _postgres_step(ci, "test")[1]
    url = f"{PREFIX}TEST_DATABASE_URL"
    assert workflow["jobs"]["browser"]["env"][url] == ci["jobs"]["test"]["env"][url]


def test_postgres_log_outlives_a_failure_and_a_timeout(workflow: dict) -> None:
    last = _steps(workflow, "browser")[-1]
    assert (last["run"], last["if"]) == ("docker logs postgres", LOG_IF)
