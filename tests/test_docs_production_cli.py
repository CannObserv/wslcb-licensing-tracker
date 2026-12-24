"""The live docs run production commands from the live release (#297).

No unit runs a checkout any more. A checkout's CLI and dev web refuse to run
with no database URL (#319), so a command here that names `uv run wslcb` would
fail as written; given production's URL, it would run whatever code is checked
out against production. AGENTS.md and docs/*.md are this host's ops reference:
their command lines name the release. README.md's setup section is for a fresh
dev install, so its quickstart keeps `uv run`, with the URL set.
"""

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
LIVE_DOCS = [REPO_ROOT / "AGENTS.md", *sorted((REPO_ROOT / "docs").glob("*.md"))]
RELEASE_CLI = "/srv/wslcb-licensing-tracker/live/.venv/bin/wslcb"

# A command line, not prose: the checkout's CLI by any of its spellings.
CHECKOUT_CLI = re.compile(
    r"^\s*(?:sudo )?"
    r"(?:uv run (?:wslcb|python -m wslcb_licensing_tracker\.cli)|(?:\./)?\.venv/bin/wslcb)\b"
)

# A checkout command that opens the database, anywhere in a line (a table cell
# too): the CLI with a subcommand, or the web. `.venv/bin/` counts only as a
# relative path; after a directory it is a release's.
NEEDS_URL = re.compile(
    r"(?:uv run |(?<![\w/}])(?:\./)?\.venv/bin/)"
    r"(?:(?:wslcb|python -m wslcb_licensing_tracker\.cli) (?!ops\b)[a-z]"
    r"|(?:python -m )?uvicorn wslcb_licensing_tracker)"
)
URL_SET = re.compile(r"\bCO_WSLCB_LICENSING_TRACKER_DATABASE_URL=\S")


def _commands(text: str) -> list[tuple[int, str]]:
    """Each line with its number, a ``\\`` continuation joined to its first line."""
    commands, start, parts = [], 0, []
    for n, line in enumerate(text.splitlines(), 1):
        start = start if parts else n
        parts.append(line.removesuffix("\\"))
        if not line.endswith("\\"):
            commands.append((start, " ".join(parts)))
            parts = []
    if parts:
        commands.append((start, " ".join(parts)))
    return commands


def _missing_url(text: str, *, one_shell: bool = False) -> list[int]:
    """Lines whose checkout command sets no URL before it.

    *one_shell*: the text is read top to bottom in one shell, so an ``export``
    covers everything below it (README.md's quickstart, not a runbook).
    """
    missing = []
    for n, command in _commands(text):
        if one_shell and command.startswith("export ") and URL_SET.search(command):
            break
        if (found := NEEDS_URL.search(command)) and not URL_SET.search(command[: found.start()]):
            missing.append(n)
    return missing


@pytest.mark.parametrize("doc", [*LIVE_DOCS, REPO_ROOT / "README.md"], ids=lambda p: p.name)
def test_a_checkout_command_names_its_database(doc):
    """With the URL unset, a checkout refuses (#319): the command would not run."""
    lines = _missing_url(doc.read_text(encoding="utf-8"), one_shell=doc.name == "README.md")
    assert not lines, f"{doc.name}: set the database URL on lines {lines}"


def test_missing_url_sees_table_cells_continuations_and_exports():
    url = "CO_WSLCB_LICENSING_TRACKER_DATABASE_URL=postgresql+asyncpg://u@h/db"
    web = "uv run uvicorn wslcb_licensing_tracker.app:app"
    assert _missing_url(f"| Test | `{web}` |") == [1]
    assert _missing_url(f"| Test | `{url} {web}` |") == []
    assert _missing_url(f"x\n{url} \\\n  uv run wslcb db check") == []
    assert _missing_url("uv run wslcb db check") == [1]
    exported = f"export {url}\nuv run wslcb db check"
    assert _missing_url(exported, one_shell=True) == []
    assert _missing_url(exported) == [2]
    assert _missing_url(f"uv run wslcb db check\nexport {url}", one_shell=True) == [1]
    assert _missing_url(".venv/bin/wslcb db check") == [1]
    assert _missing_url("`./.venv/bin/uvicorn wslcb_licensing_tracker.app:app`") == [1]
    assert _missing_url("uv run python -m uvicorn wslcb_licensing_tracker.app:app") == [1]
    assert _missing_url("uv run wslcb db check \\") == [1]
    assert _missing_url(f"{RELEASE_CLI} db check") == []
    assert _missing_url('"$rel/.venv/bin/python" -m wslcb_licensing_tracker.cli db check') == []
    assert _missing_url("uv run wslcb ops user-agent; `uv run wslcb` is prose") == []


@pytest.mark.parametrize("doc", LIVE_DOCS, ids=lambda p: p.name)
def test_no_command_runs_the_checkouts_cli(doc):
    """A command block names the live release, never the checkout's venv."""
    hits = [
        f"{doc.name}:{n}: {line.strip()}"
        for n, line in enumerate(doc.read_text(encoding="utf-8").splitlines(), 1)
        if CHECKOUT_CLI.match(line)
    ]
    assert not hits, f"use {RELEASE_CLI}:\n" + "\n".join(hits)


def test_agents_md_names_the_production_cli():
    """The one place every session reads says which CLI is production's."""
    assert RELEASE_CLI in (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")
