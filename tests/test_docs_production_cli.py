"""The live docs run production commands from the live release (#297).

No unit runs a checkout any more, but the CLI's default database URL is this
host's `wslcb`, so a checkout's `uv run wslcb` still writes to production with
whatever code is checked out. AGENTS.md and docs/*.md are this host's ops
reference: their command lines name the release. README.md's setup section is
for a fresh dev install, so its quickstart keeps `uv run`.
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
