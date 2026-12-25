"""Drift guard: `.skills/merge_mode` is `pr`, and the cadence workflow follows it (#282).

`main` takes changes by pull request only. `shipping-work` then ships in two
passes (gregoryfoster/skills#342), and the daily skills refresh hook proposes
its bump as a PR (gregoryfoster/skills#560). Both read the knob from the
primary checkout, and anything but one word (`pr` or `direct`) in a regular
file is exit 2, never `direct`. So this module asks the vendored
`merge-mode.sh` itself, against a scratch commit of the file.

`context-cadence.yml` reads the knob as committed on the branch it runs on,
but only a workflow rendered for `pr` has the PR path: a `direct` render
pushes its row to `main`, which the ruleset refuses. Byte equality with a
fresh render is not asserted: a newer template is not a broken install
(`install-cadence.sh --check` reports it, and never fails on it).

GitHub holds the CI runs of the PR that workflow opens, so its `start-checks`
job approves them (#307). That takes `actions: write`, kept to that job
alone: no checkout, no secret, no other permission.
"""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
KNOB = REPO_ROOT / ".skills" / "merge_mode"
MERGE_MODE_SH = REPO_ROOT / "skills" / "shipping-work" / "scripts" / "merge-mode.sh"
CADENCE = REPO_ROOT / ".github" / "workflows" / "context-cadence.yml"


def _clean_env() -> dict[str, str]:
    """The environment minus GIT_*, and without the user's or system's git config."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return env | {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}


def _run(*argv: str, cwd: Path) -> subprocess.CompletedProcess:
    """Run argv under `_clean_env()`."""
    return subprocess.run(  # noqa: S603 - fixed argv, repo-owned paths
        list(argv),
        cwd=cwd,
        env=_clean_env(),
        capture_output=True,
        text=True,
        check=False,
    )


def _settings(path: Path) -> list[str]:
    """The knob's words: blank lines and whole-line `#` comments dropped."""
    words: list[str] = []
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            words.extend(stripped.split())
    return words


def test_knob_is_a_tracked_regular_file() -> None:
    """Untracked, the merge would not carry it, and every reader would say `direct`."""
    git = shutil.which("git")
    assert git
    result = _run(git, "ls-files", "-s", "--", ".skills/merge_mode", cwd=REPO_ROOT)
    if result.returncode != 0:
        pytest.skip(f"not a git checkout: {result.stderr.strip()}")
    assert result.stdout, ".skills/merge_mode is not tracked"
    mode = result.stdout.split()[0]
    assert mode in {"100644", "100755"}, f"mode {mode}; the readers take only a regular file"
    assert not KNOB.is_symlink()


def test_knob_is_pr() -> None:
    """One word, `pr`: `direct` would push straight to a branch the ruleset guards."""
    assert _settings(KNOB) == ["pr"]


@pytest.mark.skipif(not MERGE_MODE_SH.is_file(), reason="skills-vendor submodule not checked out")
def test_vendored_reader_says_pr(tmp_path: Path) -> None:
    """The vendored `merge-mode.sh` prints `pr` for the committed file (exit 0)."""
    git = shutil.which("git")
    bash = shutil.which("bash")
    assert git
    assert bash
    knob = tmp_path / ".skills" / "merge_mode"
    knob.parent.mkdir()
    shutil.copyfile(KNOB, knob)
    for args in (
        ("init", "-q"),
        ("add", ".skills/merge_mode"),
        ("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "knob"),
    ):
        step = _run(git, *args, cwd=tmp_path)
        assert step.returncode == 0, step.stderr

    result = _run(bash, str(MERGE_MODE_SH), cwd=tmp_path)
    assert result.returncode == 0, f"exit {result.returncode}: {result.stderr}"
    assert result.stdout.strip() == "pr"


def test_cadence_workflow_is_rendered_for_pr() -> None:
    """The `pr` render: it may open PRs, reads the knob, and holds to the default branch."""
    text = CADENCE.read_text()
    assert "  pull-requests: write\n" in text
    assert "- name: Read the merge mode\n" in text
    assert "- name: Hold the run to the default branch\n" in text
    assert "PR_BRANCH=context/weekly-measurement" in text


def test_cadence_workflow_starts_its_own_checks() -> None:
    """`start-checks` approves the held runs, and it alone holds `actions: write` (#307)."""
    text = CADENCE.read_text()
    workflow = yaml.safe_load(text)
    jobs = workflow["jobs"]
    assert "start-checks" in jobs, "re-render with install-cadence.sh: the PR's CI stays held"

    job = jobs["start-checks"]
    # Break any link here and the job is skipped: a green run, and CI still held.
    assert job["needs"] == "measure"
    # `!cancelled()`: it also runs when `measure` fails after its push (skills#865).
    assert job["if"] == "${{ !cancelled() && needs.measure.outputs.pushed != '' }}"
    assert jobs["measure"]["outputs"]["pushed"] == "${{ steps.commit.outputs.pushed }}"
    commit = [step for step in jobs["measure"]["steps"] if step.get("id") == "commit"]
    assert len(commit) == 1
    assert "pushed=$(git rev-parse HEAD)" in commit[0]["run"]
    assert job["permissions"] == {"actions": "write"}
    # A block that names no `actions` grants none; a string (`write-all`) could.
    others = {name: j["permissions"] for name, j in jobs.items() if "permissions" in j}
    del others["start-checks"]
    for where, granted in {"the workflow": workflow["permissions"], **others}.items():
        assert isinstance(granted, dict), f"{where}: {granted}"
        assert "actions" not in granted, f"{where} grants actions: {granted['actions']}"

    # The token that may approve runs meets no checkout, action or secret.
    assert [step for step in job["steps"] if "uses" in step] == []
    assert not re.search(r"\bsecrets\b", f"{job} {workflow.get('env')}")
    assert "/approve" in str(job["steps"])
