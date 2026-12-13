"""The Tailwind hook fails CI on stale CSS (#287).

`scripts/pre-commit-tailwind.sh` rebuilds `static/css/tailwind.css` and, at
commit time, stages it. pre-commit judges "files were modified" from the
unstaged diff, so a rebuild the hook staged itself reads `Passed`: on #287 a
commit with a new template class and stale CSS passed `pre-commit run
--all-files`. Under `CI` (Actions sets `CI=true`) the hook leaves the rebuild
unstaged, so pre-commit fails and prints the diff.

The hook runs here in a scratch repo beside a stub build-css.sh, so no Tailwind
binary or network is needed.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
HOOK = REPO / "scripts" / "pre-commit-tailwind.sh"
CSS = "static/css/tailwind.css"
GIT = shutil.which("git") or "git"
BASH = shutil.which("bash") or "bash"


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(  # noqa: S603 - fixed argv
        [GIT, "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        cwd=repo,
        env=_env(),
        capture_output=True,
        text=True,
        check=False,
    )


def _env(**extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_") and k != "CI"}
    return {**env, **extra}


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    (tmp_path / "scripts").mkdir()
    shutil.copy(HOOK, tmp_path / "scripts" / HOOK.name)
    build = tmp_path / "scripts" / "build-css.sh"
    build.write_text(
        '#!/usr/bin/env bash\nset -eu\ncd "$(dirname "$0")/.."\necho rebuilt > ' + CSS + "\n"
    )
    build.chmod(0o755)
    (tmp_path / "static" / "css").mkdir(parents=True)
    (tmp_path / CSS).write_text("stale\n")
    assert _git(tmp_path, "init", "-q").returncode == 0
    _git(tmp_path, "add", "-A")
    assert _git(tmp_path, "commit", "-q", "-m", "init").returncode == 0
    return tmp_path


def _hook(repo: Path, **env: str) -> None:
    proc = subprocess.run(  # noqa: S603 - the repo's own hook
        [BASH, f"scripts/{HOOK.name}"],
        cwd=repo,
        env=_env(**env),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def _unstaged(repo: Path) -> bool:
    return _git(repo, "diff", "--quiet", "--", CSS).returncode != 0


def _staged(repo: Path) -> bool:
    return _git(repo, "diff", "--cached", "--quiet", "--", CSS).returncode != 0


def test_at_commit_time_the_rebuild_is_staged(repo: Path) -> None:
    _hook(repo)
    assert _staged(repo) and not _unstaged(repo)


def test_in_ci_the_rebuild_stays_unstaged_so_pre_commit_fails(repo: Path) -> None:
    _hook(repo, CI="true")
    assert _unstaged(repo) and not _staged(repo)


def test_fresh_css_changes_nothing_in_ci(repo: Path) -> None:
    (repo / CSS).write_text("rebuilt\n")
    _git(repo, "commit", "-q", "-am", "fresh")
    _hook(repo, CI="true")
    assert not _unstaged(repo) and not _staged(repo)
