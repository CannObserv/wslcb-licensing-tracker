"""Pin ci.yml's `gate` job to the repo's own pre-commit definition (#287).

From init-project-fastapi's `assets/test-gate-workflow.py` (skills#598, from
CannObserv/power-map#761). CI runs `pre-commit run --all-files`, the definition
every commit runs, never a hand-copied job list: a list that drifts from
.pre-commit-config.yaml checks something other than what a commit checked, and
still shows green. Derived from the repo, so these fail when the two drift:

- a local `system` hook whose tool no step in the gate job provisions;
- a second gate command, a check run beside it, or a `SKIP=`;
- a job that lets uv re-resolve a stale uv.lock;
- a job with no timeout, or a grant beyond `attest`'s `statuses: read`;
- an image pulled from Docker Hub (skills#793), whether the workflow names it
  or scripts/ci_service.sh would pull it (skills#854);
- a scripts/ci_service.sh edited by hand. One older than the vendored skill's
  only warns, with the `cp` that updates it: read a run's warnings summary
  after a skills bump;
- job names that differ from scripts/deploy_hooks.sh's CI_JOBS (#300). An extra
  name there makes deploy.sh refuse every deploy with "<name> (not in the
  run)"; a missing one lets a run without that job pass.

The last three are from the asset's sibling, `assets/test-ci-workflow.py`
(skills#797 split the asset in two; here it stays one file).

Adapted here: the permissions check allows the `attest` job's one grant, and
the asset's tested-tree test is left out: it reads a step-level attestation,
and `attest` is its own job, so it would only ever skip. The copied-script test
holds ci_service.sh alone, since there is no ci_tested.sh here, and fails where
the asset skips: `test` can't start Postgres without the script. The rules on
locks, bounds, grants and images hold browser.yml (#360) and orca.yml (#361) too.
"""

import hashlib
import re
import shlex
import subprocess
import warnings
from itertools import pairwise
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "ci.yml"
# The browser checks' own workflow (#360): every job rule here holds it too.
BROWSER = WORKFLOW.with_name("browser.yml")
# The on-demand Orca run (#361).
ORCA = WORKFLOW.with_name("orca.yml")
WORKFLOWS = [WORKFLOW, BROWSER, ORCA]
# Held elsewhere: curating-context's render, never edited here (test_merge_mode_knob.py).
NOT_HELD_HERE = {"context-cadence.yml"}
PRE_COMMIT = REPO / ".pre-commit-config.yaml"
HOOKS = REPO / "scripts" / "deploy_hooks.sh"
# Starts a job's service container from a second registry when the first
# refuses the pull (skills#854).
SERVICE = REPO / "scripts" / "ci_service.sh"
SERVICE_MARK = "# init-project-fastapi-ci-service"
VENDORED = "skills-vendor/*/skills/init-project-fastapi/assets/ci_service.sh"

GATE = "uv run pre-commit run --all-files --show-diff-on-failure"
# A local hook's first entry word -> the step that puts it on the runner's PATH.
# A remote hook's tool is pre-commit's to install, so only local hooks map. The
# Tailwind hook's entry is a script in this repo, so it needs none.
PROVIDERS = {
    "uv": "astral-sh/setup-uv",
    "npm": "actions/setup-node",
    "npx": "actions/setup-node",
}
# pre-commit 4.4 renamed `system` to `unsupported`; both mean "on the PATH".
SYSTEM = {"system", "unsupported"}
# What may run before the gate: installs, never a check.
PROVISIONING = re.compile(r"^(uv sync( --[\w-]+( [\w.-]+)?)*|npm ci)$")
MERGE_CHECK = "merge-check"
# When Docker Hub's token service, auth.docker.io, fails, every pull from Docker
# Hub fails at "Initialize containers", before any step runs, and the commit
# has no verdict for deploy.sh to read (skills#793). Credentials don't help:
# they ask the same service. Pull from another registry: for an Official
# Image, public.ecr.aws/docker/library/<name> serves the same one.
DOCKER_HUB = {
    "docker.io",
    "index.docker.io",
    "registry-1.docker.io",
    "registry.hub.docker.com",
}
# An image this repo pulls from Docker Hub on purpose, the reason beside it.
DOCKER_HUB_ALLOWED: set[str] = set()
HUB_ADVICE = (
    "pulled from Docker Hub, whose auth outages fail the job before any step "
    "runs; use another registry or name it in DOCKER_HUB_ALLOWED"
)


def _workflow(path: Path = WORKFLOW) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _jobs(path: Path = WORKFLOW) -> dict[str, dict]:
    return _workflow(path)["jobs"]


def _all_jobs() -> list[tuple[Path, str, dict]]:
    return [(path, job_id, job) for path in WORKFLOWS for job_id, job in _jobs(path).items()]


def _registry(image: str) -> str:
    """Where an image is pulled from, by Docker's reference grammar: the first
    component names a registry only with a `.`, `:` or capital in it, or as
    `localhost` (distribution/reference's splitDockerDomain)."""
    first, slash, _ = image.partition("/")
    named = "." in first or ":" in first or first != first.lower()
    if slash and (named or first == "localhost"):
        return first
    return "docker.io"


def _images() -> list[tuple[str, str]]:
    """Every image a job pulls before its steps run: container, services and
    `docker://` steps, as (where, image)."""
    found = []
    for _, job_id, job in _all_jobs():
        container = job.get("container")
        if container:
            image = container.get("image") if isinstance(container, dict) else container
            found.append((f"{job_id}.container", image))
        for svc_id, svc in (job.get("services") or {}).items():
            image = svc.get("image") if isinstance(svc, dict) else svc
            found.append((f"{job_id}.services.{svc_id}", image))
        for step in job.get("steps", []):
            uses = str(step.get("uses", ""))
            if uses.startswith("docker://"):
                found.append((f"{job_id}.uses", uses.removeprefix("docker://")))
    # GitHub starts no service, and pulls nothing, for an empty image.
    return [(where, str(image)) for where, image in found if image]


def _asked_images() -> list[tuple[str, str]]:
    """Every `--image` a step gives ci_service.sh, as (where, image). An
    expression reads as `$EXPR`, which the script takes in a tag only. An image
    in a step's own `docker run` or `docker pull` isn't read."""
    found = []
    for _, job_id, job in _all_jobs():
        for step in job.get("steps", []):
            run = str(step.get("run", ""))
            if SERVICE.name not in run:
                continue
            run = re.sub(r"\$\{\{.*?\}\}", "$EXPR", run).replace("\\\n", " ")
            words = shlex.split(run, comments=True)
            images = [b for a, b in pairwise(words) if a == "--image"]
            found += [(f"{job_id}.{SERVICE.name}", image) for image in images or [""]]
    return found


def _run(step: dict) -> str:
    return " ".join(str(step.get("run", "")).split())


def _gate() -> dict:
    """The one job whose steps run pre-commit."""
    gates = [
        job
        for job in _jobs().values()
        if any("pre-commit" in _run(step) for step in job.get("steps", []))
    ]
    assert len(gates) == 1, f"expected one job running pre-commit, found {len(gates)}"
    return gates[0]


def test_ci_runs_the_local_definition_after_provisioning_only() -> None:
    gate_runs = [
        _run(step)
        for job in _jobs().values()
        for step in job.get("steps", [])
        if "pre-commit" in _run(step)
    ]
    assert gate_runs == [GATE], f"expected exactly one `{GATE}`, found {gate_runs}"
    *before, last = _gate()["steps"]
    assert _run(last) == GATE, "the gate command is the job's last step"
    checks = [_run(step) for step in before if "run" in step and not PROVISIONING.match(_run(step))]
    assert not checks, f"not provisioning, so a second gate: {checks}"


def test_the_gate_job_is_gate() -> None:
    assert _gate() == _jobs()["gate"]


def test_every_workflow_is_held() -> None:
    """A new workflow joins WORKFLOWS, or says in NOT_HELD_HERE who holds it.
    Otherwise it has no check on its timeout, grants, lock, images or pins."""
    found = {p.name for p in WORKFLOW.parent.iterdir() if p.suffix in {".yml", ".yaml"}}
    assert found == {p.name for p in WORKFLOWS} | NOT_HELD_HERE


def test_no_hook_is_skipped() -> None:
    """`SKIP=` is a second, hand-kept list of what CI leaves out."""
    assert not re.search(r"\bSKIP\b", WORKFLOW.read_text(encoding="utf-8"))


def test_every_local_system_hook_tool_is_provisioned() -> None:
    config = yaml.safe_load(PRE_COMMIT.read_text(encoding="utf-8"))
    uses = {str(step.get("uses", "")).split("@")[0] for step in _gate()["steps"]}
    missing = []
    local_hooks = 0
    for repo in config["repos"]:
        if repo["repo"] != "local":
            continue
        for hook in repo["hooks"]:
            if hook.get("language") not in SYSTEM:
                continue
            local_hooks += 1
            tool = shlex.split(hook["entry"])[0]
            if (REPO / tool).is_file():
                continue  # a script in this repo
            if PROVIDERS.get(tool) not in uses:
                step = PROVIDERS.get(tool, "a setup step, and a PROVIDERS entry")
                missing.append(f"{hook['id']}: `{tool}` needs {step}")
    assert local_hooks, "guard the guard: the Tailwind hook is a local system hook"
    assert not missing, "; ".join(missing)


@pytest.mark.parametrize(
    ("path", "job_id"), [pytest.param(path, job_id, id=job_id) for path, job_id, _ in _all_jobs()]
)
def test_every_job_asserts_the_lock(path: Path, job_id: str) -> None:
    """UV_LOCKED=1 fails on a stale uv.lock. `uv sync --frozen` doesn't: it
    installs the stale lock, and the next `uv run` silently re-locks."""
    job = _jobs(path)[job_id]
    if not any(_run(step).startswith("uv ") for step in job.get("steps", [])):
        return
    env = {**(_workflow(path).get("env") or {}), **(job.get("env") or {})}
    assert str(env.get("UV_LOCKED")) == "1", f"{job_id}: set UV_LOCKED: '1'"


def test_jobs_are_bounded_and_read_only() -> None:
    """`attest` alone reads commit statuses; a job's `permissions` replace the
    workflow's, so its grant is `statuses: read` and nothing else."""
    for path in WORKFLOWS:
        assert _workflow(path).get("permissions") == {"contents": "read"}, path.name
    allowed = {"attest": {("statuses", "read")}}
    for _, job_id, job in _all_jobs():
        assert job.get("timeout-minutes"), f"{job_id}: no timeout-minutes"
        granted = set((job.get("permissions") or {}).items())
        extra = granted - allowed.get(job_id, set())
        assert not extra, f"{job_id}: grants {sorted(extra)}"


def _unreadable(image: str) -> bool:
    """An expression where the registry is named: nothing in the file says
    where it pulls from. One past the first `/` leaves the registry readable."""
    return "${{" in image.partition("/")[0]


def _from_docker_hub(image: str) -> bool:
    if image in DOCKER_HUB_ALLOWED:
        return False
    return _unreadable(image) or _registry(image) in DOCKER_HUB


def test_no_image_is_pulled_from_docker_hub() -> None:
    pulled, refused = _images(), []
    for where, image in _asked_images():
        # The repo's own script says what it would pull, so an edit to its
        # registries is read too.
        asked = subprocess.run(
            ["bash", str(SERVICE), "--refs", image],
            capture_output=True,
            text=True,
            check=False,
        )
        pulled += [(where, ref) for ref in asked.stdout.split()]
        if asked.returncode != 0:
            refused.append(f"{where}: {asked.stderr.strip()}")
    assert not refused, "; ".join(refused)
    assert pulled, "guard the guard: `test` pulls Postgres, so an empty list was misread"
    hub = []
    for where, image in pulled:
        if _from_docker_hub(image):
            unread = " (can't tell from the file)" if _unreadable(image) else ""
            hub.append(f"{where}: {image}{unread}")
    assert not hub, f"{HUB_ADVICE}: {'; '.join(hub)}"


def _service_version(text: str) -> int:
    found = re.search(rf"(?m)^{SERVICE_MARK}: version (\d+)$", text)
    return int(found[1]) if found else 0


def test_ci_service_is_the_skills_own_and_current() -> None:
    """The copy is never edited here: the next one would drop the edit. A lag
    only warns, so a submodule bump's own pull request stays green, and it's
    seen only where skills-vendor/ is checked out."""
    text = SERVICE.read_text(encoding="utf-8")
    line = re.compile(rf"(?m)^({SERVICE_MARK}-sha256: )(.*)$")
    recorded = line.search(text)
    zeroed = line.sub(rf"\g<1>{'0' * 64}", text)
    digest = hashlib.sha256(zeroed.encode()).hexdigest()
    assert recorded and recorded[2] == digest, (
        f"{SERVICE.name} was edited by hand: restore it from {VENDORED}, and raise "
        "the change on gregoryfoster/skills"
    )
    mine = _service_version(text)
    for path in sorted(REPO.glob(VENDORED)):
        theirs = _service_version(path.read_text(encoding="utf-8"))
        if theirs > mine:
            warnings.warn(
                f"scripts/{SERVICE.name} is version {mine}, the vendored skill's is "
                f"version {theirs}: cp {path.relative_to(REPO)} scripts/{SERVICE.name}",
                stacklevel=1,
            )


def test_job_names_are_the_deploy_gates_ci_jobs() -> None:
    """deploy.sh's ci_gate refuses a run missing any CI_JOBS name. merge-check
    may be named or not: core version 2 reads its skip (skills#776)."""
    if not HOOKS.is_file():
        pytest.skip("no scripts/deploy_hooks.sh: nothing deploys on CI's verdict")
    # GitHub Actions exports CI=true: unset it, or a hooks file without CI= reads it.
    script = (
        'unset CI CI_WORKFLOW CI_JOBS; source "$1"; '
        'printf "%s\\n" "${CI:-github}" "${CI_WORKFLOW:-ci.yml}" "${CI_JOBS[@]}"'
    )
    ci, workflow, *ci_jobs = subprocess.run(
        ["bash", "-c", script, "_", str(HOOKS)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    if ci == "none":
        pytest.skip("CI=none in deploy_hooks.sh: deploys don't ask CI")
    assert workflow == WORKFLOW.name, f"CI_WORKFLOW is {workflow}, not {WORKFLOW.name}"
    names = {job.get("name", job_id) for job_id, job in _jobs().items()}
    work, named = names - {MERGE_CHECK}, set(ci_jobs) - {MERGE_CHECK}
    assert named == work, f"CI_JOBS {sorted(ci_jobs)}, jobs {sorted(names)}"
