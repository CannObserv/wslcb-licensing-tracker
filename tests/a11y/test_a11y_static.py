# ensuring-accessibility guard asset test_a11y_static.py v2
"""Static a11y lint over the repo's template source: the `lint` tier.

Copied unedited by the ensuring-accessibility skill's `guard` mode, beside
`a11y_html.py`, whose docstring lists the rules. It runs in the default suite,
so it holds at commit. It reads two fixtures from the drafted `conftest.py`:

- `a11y_template_paths`: repo-relative paths to scan, as `git ls-files` takes
  them literally; a trailing `/` is a directory;
- `a11y_static_allow`: `{"<path>:<rule>": "<reason>"}`. An entry that matches
  no finding fails as stale, so the list can only shrink honestly.

Scanning no template at all fails: an empty sweep is not a pass.
"""

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SUFFIXES = (".html", ".htm", ".jinja", ".jinja2", ".j2", ".blade.php")
# A commit hook in a linked worktree gets GIT_DIR, and git then answers the
# current directory as the repo root. Without these it finds the repo itself.
# GIT_INDEX_FILE stays: it names the index being committed, which `ls-files`
# must read.
HOOK_GIT = ("GIT_DIR", "GIT_WORK_TREE")


def _checker():
    name = "_a11y_html_for_static"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, HERE / "a11y_html.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(
        ["git", "--literal-pathspecs", *args],
        cwd=cwd,
        env={k: v for k, v in os.environ.items() if k not in HOOK_GIT},
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _templates(paths: list) -> tuple[Path, list]:
    root = Path(_git("rev-parse", "--show-toplevel", cwd=HERE).strip())
    listed = _git("ls-files", "-z", "--", *paths, cwd=root).split("\0")
    return root, sorted(p for p in listed if p.endswith(SUFFIXES))


def test_templates_meet_the_static_rules(a11y_template_paths, a11y_static_allow):
    checker = _checker()
    root, files = _templates(a11y_template_paths)
    where = a11y_template_paths
    assert files, f"no template found under {where}: an empty sweep is not a pass"
    problems, used, skipped = [], set(), 0
    for rel in files:
        found, skips = checker.check_template((root / rel).read_text(encoding="utf-8"))
        skipped += len(skips)
        for f in found:
            key = f"{rel}:{f.rule}"
            if key in a11y_static_allow:
                used.add(key)
            else:
                problems.append(f"{rel}:{f.line} {f.rule} {f.message}")
    stale = sorted(set(a11y_static_allow) - used)
    problems += [f"stale allow entry {key}: it matches no finding" for key in stale]
    summary = f"{len(files)} templates scanned, {skipped} template-built tags skipped"
    assert not problems, summary + "\n" + "\n".join(problems)
