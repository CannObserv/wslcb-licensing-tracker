"""Pin ci.yml's `gate` job to the repo's own pre-commit definition (#287).

From init-project-fastapi's `assets/test-gate-workflow.py` (skills#598, from
CannObserv/power-map#761). CI runs `pre-commit run --all-files`, the definition
every commit runs, never a hand-copied job list: a list that drifts from
.pre-commit-config.yaml checks something other than what a commit checked, and
still shows green. Derived from the repo, so these fail when the two drift:

- a local `system` hook whose tool no step in the gate job provisions;
- a second gate command, a check run beside it, or a `SKIP=`;
- a job that lets uv re-resolve a stale uv.lock;
- a job with no timeout, or a grant beyond `attest`'s `statuses: read`.

Adapted here: the asset's CI_JOBS test is dropped (no scripts/deploy_hooks.sh;
nothing deploys on CI's verdict, so it would only ever skip), and the
permissions check allows the `attest` job's one grant.
"""

import re
import shlex
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "ci.yml"
PRE_COMMIT = REPO / ".pre-commit-config.yaml"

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


def _workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _jobs() -> dict[str, dict]:
    return _workflow()["jobs"]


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


@pytest.mark.parametrize("job_id", sorted(_jobs()))
def test_every_job_asserts_the_lock(job_id: str) -> None:
    """UV_LOCKED=1 fails on a stale uv.lock. `uv sync --frozen` doesn't: it
    installs the stale lock, and the next `uv run` silently re-locks."""
    job = _jobs()[job_id]
    if not any(_run(step).startswith("uv ") for step in job.get("steps", [])):
        return
    env = {**(_workflow().get("env") or {}), **(job.get("env") or {})}
    assert str(env.get("UV_LOCKED")) == "1", f"{job_id}: set UV_LOCKED: '1'"


def test_jobs_are_bounded_and_read_only() -> None:
    """`attest` alone reads commit statuses; a job's `permissions` replace the
    workflow's, so its grant is `statuses: read` and nothing else."""
    assert _workflow().get("permissions") == {"contents": "read"}
    allowed = {"attest": {("statuses", "read")}}
    for job_id, job in _jobs().items():
        assert job.get("timeout-minutes"), f"{job_id}: no timeout-minutes"
        granted = set((job.get("permissions") or {}).items())
        extra = granted - allowed.get(job_id, set())
        assert not extra, f"{job_id}: grants {sorted(extra)}"
