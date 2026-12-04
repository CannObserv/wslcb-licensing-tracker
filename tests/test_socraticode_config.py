"""Drift guards for SocratiCode's client config: a client of co-index's shared store (#234).

`.claude/settings.local.json` holds this host's ``QDRANT_API_KEY``, the cohort's
single global key: a leak from any repo means rotating it on every host at once,
with no overlap window, and this repo is public. So the file must stay ignored
*and* untracked, and git itself is asked rather than `.gitignore` read.

Shape from CannObserv/notifier's ``tests/deploy/test_socraticode_config.py``.
"""

import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

#: The file holding this host's QDRANT_API_KEY. Never tracked, always ignored.
SETTINGS_LOCAL = ".claude/settings.local.json"

#: A path that is tracked and not ignored: the negative control for the probes
#: below, which both read a non-zero exit as "safe".
TRACKED_CONTROL = "AGENTS.md"


def _git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed argv, repo-owned paths
        ["git", *args],  # noqa: S607 - git from PATH, as every hook here runs it
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


def test_settings_local_is_not_tracked():
    """Tracked beats ignored: a file already in the index is committed regardless.

    `git check-ignore --no-index` reports the rule even for a staged path, so
    the ignore test alone goes blind in exactly this state (CannObserv/archiver
    cf97c97). And the remedy differs: a tracked key is a rotation, not a rule.
    """
    tracked = _git("ls-files", "--error-unmatch", SETTINGS_LOCAL).returncode == 0
    assert not tracked, (
        f"{SETTINGS_LOCAL} is TRACKED by git: it holds the cohort's single "
        f"QDRANT_API_KEY. Rotate the key, then: git rm --cached {SETTINGS_LOCAL}"
    )


def test_settings_local_is_ignored_by_a_tracked_rule():
    """The rule must come from `.gitignore`, not this host's info/exclude.

    A local exclude protects one checkout; a fresh clone, or this checkout once
    the merge bridge is dropped, would pick the key up with `git add -A`.
    """
    probe = _git("check-ignore", "-v", SETTINGS_LOCAL)
    assert probe.returncode == 0, f"{SETTINGS_LOCAL} is not git-ignored: it would be committed"
    source = probe.stdout.split(":", 1)[0]
    carried = _git("ls-files", "--error-unmatch", source).returncode == 0
    assert carried, (
        f"{SETTINGS_LOCAL} is ignored only by {source!r}, which the repo does not "
        "track: add the rule to .gitignore"
    )


def test_the_probes_discriminate():
    """Both probes above read a failing git as "safe"; a known path proves they answer."""
    assert _git("ls-files", "--error-unmatch", TRACKED_CONTROL).returncode == 0, (
        f"{TRACKED_CONTROL} is tracked, so the tracked probe is not answering"
    )
    assert _git("check-ignore", "-q", TRACKED_CONTROL).returncode != 0, (
        f"{TRACKED_CONTROL} is not ignored, so the ignore probe is not answering"
    )
