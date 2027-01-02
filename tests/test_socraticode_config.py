"""Drift guards for SocratiCode's client config: a client of co-index's shared store (#234).

`.claude/settings.local.json` holds this host's ``QDRANT_API_KEY``, the cohort's
single global key: a leak from any repo means rotating it on every host at once,
with no overlap window, and this repo is public. So the file must stay ignored
*and* untracked, and git itself is asked rather than `.gitignore` read.

Shape from CannObserv/notifier's ``tests/deploy/test_socraticode_config.py``.
"""

import json
import subprocess
from pathlib import Path

import pytest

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


# --- The client config: projectId and the env block, one commit (#234) -------
#
# Without a projectId the collections are named sha256(<abs path>)[:12], so a
# server carrying the env block and no projectId indexes under that hash into
# the *shared* store. Hence the two land together, and are pinned together.

CONFIG = REPO_ROOT / ".socraticode.json"
CLAUDE_SETTINGS = REPO_ROOT / ".claude" / "settings.json"

#: Upstream's own validator (config.js assertValidProjectId) throws on anything else.
PROJECT_ID_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")

#: co-index's endpoints and the cohort's embedder. QDRANT_URL carries the full
#: MagicDNS name because the certificate names it and the key needs TLS.
CLIENT_ENV = {
    "QDRANT_MODE": "external",
    "QDRANT_URL": "https://index.taild0fb76.ts.net:6333",
    "OLLAMA_MODE": "external",
    "OLLAMA_URL": "http://index:11434",
    "EMBEDDING_MODEL": "nomic-embed-text",
    "EMBEDDING_DIMENSIONS": "768",
}

#: Set anywhere a server reads, these split or widen the shared namespace while
#: every health check stays green: the prefix also renames the store-wide
#: socraticode_metadata collection; branch-awareness suffixes a path-hash id.
#: QDRANT_HOST builds a URL on QDRANT_PORT (default 16333, not 6333), which
#: reads as a network fault.
NEVER_SET = ("QDRANT_COLLECTION_PREFIX", "SOCRATICODE_BRANCH_AWARE", "QDRANT_HOST")

#: Everywhere one of those could reach the MCP server's environment on this host.
#: The repo's .env holds secrets, so a guard reduces to a bool before asserting
#: (notifier#73). Not production's .env under /etc: only the units load it, and
#: no test may open it (#389).
NAMESPACE_GUARD_FILES = [
    REPO_ROOT / ".env",
    CLAUDE_SETTINGS,
    REPO_ROOT / SETTINGS_LOCAL,
]


def _settings_env() -> dict:
    return json.loads(CLAUDE_SETTINGS.read_text(encoding="utf-8")).get("env", {})


def test_socraticode_json_names_the_repo():
    """`wslcb-licensing-tracker`: the collections read as codebase_wslcb-licensing-tracker.

    Upstream swallows a parse error and falls back to the path hash, silently,
    so a malformed file fails here instead.
    """
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    assert config.get("projectId") == "wslcb-licensing-tracker"
    assert set(config["projectId"]) <= PROJECT_ID_CHARS


#: address-validator's API is what this repo calls (#277). On an external store
#: the path only selects the collection, so on this host it is a one-file stub.
LINKED_PROJECTS = ["../address-validator"]


def test_socraticode_json_links_address_validator():
    """`../address-validator`, relative: an absolute path ties the file to one host.

    Never the repo itself: a self-link searches this collection twice.
    """
    links = json.loads(CONFIG.read_text(encoding="utf-8")).get("linkedProjects")
    assert links == LINKED_PROJECTS
    for link in links:
        assert not Path(link).is_absolute(), link
        assert (REPO_ROOT / link).resolve() != REPO_ROOT, link


def test_settings_declare_the_shared_store():
    env = _settings_env()
    drift = {k: env.get(k) for k, v in CLIENT_ENV.items() if env.get(k) != v}
    assert not drift, f".claude/settings.json env drifts from co-index's client config: {drift}"


@pytest.mark.parametrize("path", NAMESPACE_GUARD_FILES, ids=lambda p: str(p))
@pytest.mark.parametrize("variable", NEVER_SET)
def test_namespace_guards_are_not_set_anywhere(variable, path):
    if not path.exists():
        pytest.skip(f"{path} not present on this machine")
    try:
        text = path.read_text(encoding="utf-8")
    except PermissionError:
        pytest.skip(f"{path} is not readable here")
    declares = variable in text
    assert not declares, f"{path.name} sets {variable}"
