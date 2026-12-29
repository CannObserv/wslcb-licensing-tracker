"""What orca.yml runs, and when (#361): on demand only.

- Triggers: a push to an ``orca/**`` branch, and a manual run. Never a PR, a push
  to main or a schedule: the operator's call (2026-12-28), to save CI time.
- Three ``listen`` jobs stay green when Orca doesn't start, and ``report`` alone
  gives the verdict. What it calls "not heard" is tests/js/test_orca.js's.
- The run is of this checkout, so it hears the pages of the commit pushed.

What every workflow must hold (timeouts, permissions, the uv lock, images, SHA
pins) is in test_gate_workflow.py and test_ci_test_job.py.
"""

import json
import re
from pathlib import Path

import pytest
import yaml

from . import test_ci_test_job as ci_yml
from .test_ci_test_job import LOG_IF, PREFIX, PYTHON, _postgres_step, _runs, _steps, _uses

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "orca.yml"
ORCA = REPO / "tests" / "orca"


@pytest.fixture(scope="module")
def workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def ci() -> dict:
    return yaml.safe_load(ci_yml.WORKFLOW.read_text(encoding="utf-8"))


def test_it_runs_on_demand_only(workflow: dict) -> None:
    on = workflow[True]  # YAML 1.1 reads the bare key `on` as a boolean
    assert on == {"push": {"branches": ["orca/**"]}, "workflow_dispatch": None}


def test_no_job_shares_a_name_with_a_required_check(workflow: dict, ci: dict) -> None:
    """A check run counts by its name, on whichever branch it ran."""
    assert set(workflow["jobs"]) == {"listen", "report"}
    assert not {"listen", "report"} & (set(ci["jobs"]) | {"browser"})
    assert not [job for job in workflow["jobs"].values() if "name" in job]


def test_it_reads_no_secret(workflow: dict) -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "secrets." not in text
    assert "github.token" not in text
    for job in workflow["jobs"]:
        for step in _uses(workflow, job, "actions/checkout"):
            assert step["with"] == {"persist-credentials": False}, "this repo, at the commit pushed"


def test_three_jobs_listen_and_one_reports(workflow: dict) -> None:
    listen, report = workflow["jobs"]["listen"], workflow["jobs"]["report"]
    assert listen["strategy"] == {"fail-fast": False, "matrix": {"run": [1, 2, 3]}}
    assert report["needs"] == "listen"
    assert report["if"] == "${{ !cancelled() }}", "a job that failed is reported as not heard"
    assert "node tests/orca/report.mjs --runs 3 --dir heard" in _runs(workflow, "report")
    (upload,) = _uses(workflow, "listen", "actions/upload-artifact")
    assert upload["with"]["name"] == "run-${{ matrix.run }}"
    assert upload["if"] == "${{ !cancelled() }}"


def test_it_listens_to_the_seeded_app(workflow: dict, ci: dict) -> None:
    assert workflow["jobs"]["listen"]["runs-on"] == "ubuntu-26.04", "the pinned Orca needs it"
    (setup,) = _uses(workflow, "listen", "astral-sh/setup-uv")
    assert setup["with"]["python-version"] == PYTHON
    assert _postgres_step(workflow, "listen")[1] == _postgres_step(ci, "test")[1]
    url = f"{PREFIX}TEST_DATABASE_URL"
    env = workflow["jobs"]["listen"]["env"]
    assert env[url] == ci["jobs"]["test"]["env"][url]
    runs = " ".join(_runs(workflow, "listen"))
    assert "tests/orca/serve.py" in runs
    # The throwaway start comes first: 6 of the trial's 42 first starts failed.
    assert runs.index("--warm-up") < runs.index("--held")


def test_postgres_log_outlives_a_failure_and_a_timeout(workflow: dict) -> None:
    last = _steps(workflow, "listen")[-1]
    assert (last["run"], last["if"]) == ("docker logs postgres", LOG_IF)


def test_what_it_installs_is_pinned() -> None:
    package = json.loads((ORCA / "package.json").read_text(encoding="utf-8"))
    lock = json.loads((ORCA / "package-lock.json").read_text(encoding="utf-8"))
    for name, version in package["dependencies"].items():
        assert re.fullmatch(r"\d+\.\d+\.\d+", version), name
        assert lock["packages"][f"node_modules/{name}"]["version"] == version
    fetch = (ORCA / "fetch-orca.sh").read_text(encoding="utf-8")
    assert re.search(r"^sum=[0-9a-f]{64}$", fetch, re.MULTILINE)
    assert fetch.index("sha256sum -c") < fetch.index("tar -xzf")


def test_the_suite_never_collects_the_server() -> None:
    """Named `test_*.py`, it would hold the local gate for its whole wait."""
    assert (ORCA / "serve.py").is_file()
    assert not list(ORCA.glob("test_*.py"))
