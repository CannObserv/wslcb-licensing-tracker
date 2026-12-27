"""What ci.yml runs, and on what (#287): pinned so a quiet edit can't thin it.

- Triggers: PRs and pushes to main, a manual run, and a daily schedule.
- The interpreter, Node and Postgres majors match the host's (Python 3.12.3,
  Node 26.13.1, PostgreSQL 16.15), so the warning ratchet (#216) and the jsdom
  harness (#232) see what the host sees.
- `test` runs the whole suite against Postgres with REQUIRE_PG_TESTS=1 (a
  missing URL fails the session) and the runner's skip pin, then the JS harness.
- `browser` runs axe over the pages in Chromium (#306), attested or not: the
  local gate has no browser, so its attestation says nothing about this tier.
- Every action is a commit SHA with its release tag in a comment.
"""

import re
import shlex
from pathlib import Path

import pytest
import yaml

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
AXE = (
    "uv run --group browser pytest -rs --no-cov --expect-skips tests/ci/no_skips.txt "
    "tests/a11y/test_a11y_axe.py tests/a11y/test_opened_states.py"
)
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
    while no `name:` overrides it. Which of the four it requires is set there
    (#332); pr-merge.sh and deploy.sh wait for them all."""
    assert set(ci["jobs"]) == {"gate", "attest", "test", "browser"}
    assert not [job for job in ci["jobs"].values() if "name" in job]


def test_every_job_runs_on_the_hosts_release(ci: dict) -> None:
    assert {job["runs-on"] for job in ci["jobs"].values()} == {RUNNER}


@pytest.mark.parametrize("job", ["gate", "test", "browser"])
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


@pytest.mark.parametrize("job", ["test", "browser"])
def test_postgres_log_outlives_a_failure(ci: dict, job: str) -> None:
    """`services:` printed the server's log when the job ended; a step doesn't."""
    steps = _steps(ci, job)
    _, options = _postgres_step(ci, job)
    assert steps[-1]["run"] == f"docker logs {options['--name'][0]}"
    assert steps[-1]["if"] == "${{ failure() && steps.postgres.outcome == 'success' }}"


# Names the app never reads: gh's token and the steps' own, and the deploy
# harness's switch (deploying-releases, #297) and the a11y tiers' (#306).
NOT_THE_APPS = frozenset({"GH_TOKEN", "REPO", "HEAD", "GNUBIN_REQUIRED", "A11Y_TIERS"})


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


def test_the_browser_job_runs_axe_and_may_not_skip(ci: dict) -> None:
    """Every way the tier can skip (no switch, no Playwright, no database) is a
    failure here: nothing else runs it (#306)."""
    job = ci["jobs"]["browser"]
    assert "if" not in job
    assert "needs" not in job
    assert job["env"]["A11Y_TIERS"] == "browser"
    assert str(job["env"][f"{PREFIX}REQUIRE_PG_TESTS"]) == "1"
    runs = _runs(ci, "browser")
    # No --with-deps: it runs apt-get, and a slow mirror nearly timed the job out (#342).
    install = "uv run --group browser playwright install --only-shell chromium"
    assert runs[-2:] == [AXE, "docker logs postgres"]
    assert runs.index("uv sync --dev --group browser") < runs.index(install) < runs.index(AXE)
    pin = (REPO / "tests/ci/no_skips.txt").read_text(encoding="utf-8").splitlines()
    assert not [line for line in pin if line.strip() and not line.startswith("#")]


def test_the_browser_job_has_tests_postgres(ci: dict) -> None:
    assert _postgres_step(ci, "browser")[1] == _postgres_step(ci, "test")[1]
    url = f"{PREFIX}TEST_DATABASE_URL"
    assert ci["jobs"]["browser"]["env"][url] == ci["jobs"]["test"]["env"][url]


def test_every_action_is_a_sha_with_its_tag() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    assert len(PIN.findall(text)) == len(USES.findall(text)), "a `uses:` not pinned to a SHA"
