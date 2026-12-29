"""What ci.yml runs, and on what (#287): pinned so a quiet edit can't thin it.

- Triggers: PRs and pushes to main, a manual run, and a daily schedule.
- The interpreter, Node and Postgres majors match the host's (Python 3.12.3,
  Node 26.13.1, PostgreSQL 16.15), so the warning ratchet (#216) and the jsdom
  harness (#232) see what the host sees.
- `test` runs the whole suite against Postgres with REQUIRE_PG_TESTS=1 (a
  missing URL fails the session) and the runner's skip pin, then the JS harness.
- Every action is a commit SHA with its release tag in a comment, in browser.yml
  and orca.yml too. The rest of those two is test_browser_workflow.py's (#360)
  and test_orca_workflow.py's (#361).
"""

import re
import shlex
from pathlib import Path

import pytest
import yaml

from .test_gate_workflow import WORKFLOWS

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "ci.yml"
PREFIX = "CO_WSLCB_LICENSING_TRACKER_"
RUNNER = "ubuntu-24.04"  # the host's release; ubuntu-latest moves (processor#81)
PYTHON = "3.12"
NODE = "26"
# The host's major. scripts/ci_service.sh picks the registry: mirror.gcr.io, then
# ECR Public, never Docker Hub (#324; held by test_gate_workflow.py).
POSTGRES = "postgres:16"
PYTEST = "uv run pytest -rs --expect-skips tests/ci/runner_skips.txt"
# Not failure(): GitHub cancels a job that reaches timeout-minutes, and failure()
# is false in a cancelled job, so the log was missing when it mattered (#359).
LOG_IF = "${{ !success() && steps.postgres.outcome == 'success' }}"
PIN = re.compile(r"^[ \t]+(?:- )?uses: ([^@\s]+)@([0-9a-f]{40}) # v\d+\.\d+\.\d+$", re.MULTILINE)
USES = re.compile(r"^[ \t]+(?:- )?uses:", re.MULTILINE)


@pytest.fixture(scope="module")
def ci() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _steps(ci: dict, job: str) -> list[dict]:
    return ci["jobs"][job]["steps"]


def _runs(ci: dict, job: str) -> list[str]:
    return [" ".join(str(s["run"]).split()) for s in _steps(ci, job) if "run" in s]


def _uses(ci: dict, job: str, action: str) -> list[dict]:
    return [s for s in _steps(ci, job) if str(s.get("uses", "")).startswith(action + "@")]


def test_triggers(ci: dict) -> None:
    on = ci[True]  # YAML 1.1 reads the bare key `on` as a boolean
    assert on["push"] == {"branches": ["main"]}
    assert on["pull_request"] == {"branches": ["main"]}
    assert "workflow_dispatch" in on
    (schedule,) = on["schedule"]
    assert re.fullmatch(r"\d+ \d+ \* \* \*", schedule["cron"]), "daily"


def test_the_required_contexts_are_the_job_ids(ci: dict) -> None:
    """Ruleset 29370263 requires checks by check-run name, which is the job id
    while no `name:` overrides it. `browser` can't be one: a required check that
    a path filter skips stays pending, and blocks the PR (#360)."""
    assert set(ci["jobs"]) == {"gate", "attest", "test"}
    assert not [job for job in ci["jobs"].values() if "name" in job]


def test_every_job_runs_on_the_hosts_release(ci: dict) -> None:
    assert {job["runs-on"] for job in ci["jobs"].values()} == {RUNNER}


@pytest.mark.parametrize("job", ["gate", "test"])
def test_python_is_the_hosts_minor(ci: dict, job: str) -> None:
    (setup,) = _uses(ci, job, "astral-sh/setup-uv")
    assert setup["with"]["python-version"] == PYTHON


def test_node_is_the_hosts_major(ci: dict) -> None:
    (setup,) = _uses(ci, "test", "actions/setup-node")
    assert str(setup["with"]["node-version"]) == NODE


def _postgres_step(ci: dict, job: str = "test") -> tuple[int, dict[str, list[str]]]:
    """Where *job* starts Postgres, and the options it gives ci_service.sh."""
    ((at, step),) = [
        (i, s) for i, s in enumerate(_steps(ci, job)) if "ci_service.sh" in str(s.get("run"))
    ]
    assert step["id"] == "postgres"
    assert "if" not in step
    bash, script, *words = shlex.split(step["run"])
    assert (bash, script) == ("bash", "$GITHUB_WORKSPACE/scripts/ci_service.sh")
    options: dict[str, list[str]] = {}
    for name, value in zip(words[::2], words[1::2], strict=True):
        options.setdefault(name, []).append(value)
    return at, options


def test_postgres_service(ci: dict) -> None:
    """A step, not `services:`, which takes one image: its registry refusing the
    pull failed the job before any step ran (#324)."""
    job = ci["jobs"]["test"]
    assert not [name for name, j in ci["jobs"].items() if "services" in j]
    _, options = _postgres_step(ci)
    assert options["--image"] == [POSTGRES]
    assert options["--name"] == ["postgres"]
    assert options["--publish"] == ["5432:5432"]
    env = dict(pair.split("=", 1) for pair in options["--env"])
    db, user, password = (env[f"POSTGRES_{k}"] for k in ("DB", "USER", "PASSWORD"))
    # -h: the image's first start listens on the socket only, then restarts.
    assert options["--health-cmd"] == [f"pg_isready -h 127.0.0.1 -U {user} -d {db}"]
    assert job["env"][f"{PREFIX}TEST_DATABASE_URL"] == (
        f"postgresql+asyncpg://{user}:{password}@localhost:5432/{db}"
    )
    assert str(job["env"][f"{PREFIX}REQUIRE_PG_TESTS"]) == "1"


def test_postgres_is_up_before_the_migration(ci: dict) -> None:
    at, _ = _postgres_step(ci)
    (migrate,) = [i for i, s in enumerate(_steps(ci, "test")) if "alembic" in str(s.get("run", ""))]
    assert at < migrate


def _starts_postgres() -> list[tuple[str, str]]:
    """Every (workflow file, job) with a step that runs ci_service.sh."""
    return [
        (path.name, job)
        for path in WORKFLOWS
        for job, body in yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"].items()
        if any("ci_service.sh" in str(step.get("run")) for step in body["steps"])
    ]


def test_which_jobs_start_postgres() -> None:
    """Guard the guard below: an empty list would pass it."""
    assert set(_starts_postgres()) == {
        ("ci.yml", "test"),
        ("browser.yml", "browser"),
        ("orca.yml", "listen"),
    }


@pytest.mark.parametrize(("name", "job"), _starts_postgres())
def test_postgres_logs_the_lock_a_stuck_test_waits_on(name: str, job: str) -> None:
    """Off by default, so the log printed after a timeout never named it (#370)."""
    workflow = yaml.safe_load((WORKFLOW.parent / name).read_text(encoding="utf-8"))
    at, options = _postgres_step(workflow, job)
    env = dict(pair.split("=", 1) for pair in options["--env"])
    step = _steps(workflow, job)[at + 1]
    # ON_ERROR_STOP: without it psql goes on past a failed -c, and exits 0.
    assert shlex.split(step["run"]) == [
        *("docker", "exec", options["--name"][0]),
        *("psql", "-U", env["POSTGRES_USER"], "-d", "postgres", "-v", "ON_ERROR_STOP=1"),
        *("-c", "ALTER SYSTEM SET log_lock_waits = on"),
        *("-c", "SELECT pg_reload_conf()"),
    ]
    assert "if" not in step


def test_postgres_log_outlives_a_failure_and_a_timeout(ci: dict) -> None:
    """`services:` printed the server's log when the job ended; a step doesn't."""
    last = _steps(ci, "test")[-1]
    _, options = _postgres_step(ci)
    assert last["run"] == f"docker logs {options['--name'][0]}"
    assert last["if"] == LOG_IF


# Names the app never reads: gh's token and the steps' own, and the deploy
# harness's switch (deploying-releases, #297).
NOT_THE_APPS = frozenset({"GH_TOKEN", "REPO", "HEAD", "GNUBIN_REQUIRED"})


def test_no_unprefixed_env_name(ci: dict) -> None:
    """#204: the app reads prefixed names only, so a bare DATABASE_URL is a no-op."""
    for name, job in ci["jobs"].items():
        envs = [job.get("env") or {}, *[s.get("env") or {} for s in job.get("steps", [])]]
        for key in (k for env in envs for k in env):
            assert key.startswith(PREFIX) or key in NOT_THE_APPS, (name, key)


def test_the_deploy_harness_may_not_skip_on_the_runner(ci: dict) -> None:
    """#297: tests/deploy's harness skips off Linux; on the runner a skip fails."""
    assert str(ci["jobs"]["test"]["env"]["GNUBIN_REQUIRED"]) == "1"


def test_the_migration_replays_from_empty_into_the_test_database(ci: dict) -> None:
    """`alembic check` is deliberately absent: on this schema it reports nine
    false drifts (an expression index, trigram/GIN and tsvector indexes, unique
    indexes read as constraints; measured on #287)."""
    (step,) = [s for s in _steps(ci, "test") if "alembic" in str(s.get("run", ""))]
    assert step["run"].strip() == "uv run alembic upgrade head"
    url = "${{ env." + PREFIX + "TEST_DATABASE_URL }}"
    assert step["env"] == {f"{PREFIX}DATABASE_URL": url}
    every_run = [r for job in ci["jobs"] for r in _runs(ci, job)]
    assert not [r for r in every_run if "alembic check" in r]


def test_the_whole_suite_runs_with_the_skip_pin(ci: dict) -> None:
    """No marker or keyword filter, no -x, coverage on (addopts)."""
    runs = _runs(ci, "test")
    assert [r for r in runs if "pytest" in r] == [PYTEST]
    assert runs.index("uv run alembic upgrade head") < runs.index(PYTEST)


def test_the_js_harness_runs_in_test(ci: dict) -> None:
    """In `test`, so an attested commit skips it with the gate run that ran it."""
    runs = _runs(ci, "test")
    assert runs.index("npm ci") < runs.index("npm run test:js")
    assert not [r for r in _runs(ci, "gate") if "npm" in r]


def test_test_checks_out_the_skill_submodules(ci: dict) -> None:
    """The wrapper execs the vendored gate, and the knob tests read vendored skills."""
    (checkout,) = _uses(ci, "test", "actions/checkout")
    assert checkout["with"]["submodules"] == "recursive"


@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda p: p.name)
def test_every_action_is_a_sha_with_its_tag(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    assert len(PIN.findall(text)) == len(USES.findall(text)), "a `uses:` not pinned to a SHA"
