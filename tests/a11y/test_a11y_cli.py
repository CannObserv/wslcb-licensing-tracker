# ensuring-accessibility guard asset test_a11y_cli.py v2
"""Command-line output a screen reader and a log can read: the CLI tier.

Copied unedited by the ensuring-accessibility skill's `guard` mode. For each
`[project.scripts]` entry in the repo's `pyproject.toml`, and each command
the drafted `conftest.py` lists in `a11y_cli_commands` (`{name: argv}`), it
runs `--help` twice and asserts:

- **piped**, with a colour-capable `TERM`: no ANSI escape (`\\x1b[`) and no
  carriage-return redraw (`\\r`), since neither belongs off a terminal;
- **under a pty with `NO_COLOR=1`**: no ANSI escape (no-color.org). Click
  doesn't read `NO_COLOR` itself, so pass `color=False` when it's set.

`a11y_cli_skip` (`{script name: reason}`) leaves out a script that can't
answer `--help`. A command that exits non-zero fails, and a project with no
command at all fails rather than passing empty. Needs POSIX for the pty.
"""

import os
import pty
import select
import subprocess
import sys
import time
import tomllib
from pathlib import Path

ESC = b"\x1b["
END = b"\x00a11y-end\x00"
TIMEOUT = 30
STRIPPED = ("NO_COLOR", "FORCE_COLOR", "CLICOLOR_FORCE", "TERM")
# A commit hook in a linked worktree gets GIT_DIR, and git then answers the
# current directory as the repo root. Without these it finds the repo itself.
HOOK_GIT = ("GIT_DIR", "GIT_WORK_TREE")


def _root() -> Path:
    out = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        cwd=Path(__file__).resolve().parent,
        env={k: v for k, v in os.environ.items() if k not in HOOK_GIT},
        capture_output=True,
        text=True,
    )
    return Path(out.stdout.strip()) if out.returncode == 0 else Path.cwd()


def _entry_argv(name: str, target: str) -> list:
    module, _, attr = target.partition(":")
    code = (
        "import importlib, sys\n"
        f"sys.argv[0] = {name!r}\n"
        f"obj = importlib.import_module({module.strip()!r})\n"
        f"for part in {attr.strip()!r}.split('.'):\n"
        "    obj = getattr(obj, part)\n"
        "sys.exit(obj())\n"
    )
    return [sys.executable, "-c", code]


def _commands(root: Path, extra: dict, skip: dict) -> dict:
    commands = {}
    pyproject = root / "pyproject.toml"
    if pyproject.exists():
        with pyproject.open("rb") as f:
            scripts = tomllib.load(f).get("project", {}).get("scripts", {})
        for name, target in scripts.items():
            if name not in skip:
                commands[name] = _entry_argv(name, target)
    commands.update(extra)
    return commands


def _env(**extra) -> dict:
    env = {k: v for k, v in os.environ.items() if k not in STRIPPED}
    env.update(extra)
    return env


def _piped(argv: list, root: Path) -> tuple:
    r = subprocess.run(
        [*argv, "--help"],
        cwd=root,
        capture_output=True,
        env=_env(TERM="xterm-256color"),
        timeout=TIMEOUT,
    )
    return r.returncode, r.stdout + r.stderr


def _in_pty(argv: list, root: Path) -> tuple:
    """The command's exit and everything it printed to a terminal.

    A read that stops early finds no escape, which would pass. macOS can drop
    unread output when the last holder closes the terminal, so the follower
    stays open here; Linux can deliver it after the command has exited, so END
    goes down the same terminal then, and the read ends when it arrives.
    """
    leader, follower = pty.openpty()
    out, ended, deadline = b"", False, time.monotonic() + TIMEOUT
    try:
        proc = subprocess.Popen(
            [*argv, "--help"],
            cwd=root,
            stdin=follower,
            stdout=follower,
            stderr=follower,
            env=_env(TERM="xterm-256color", NO_COLOR="1"),
            close_fds=True,
        )
        while END not in out:
            if time.monotonic() > deadline:
                proc.kill()
                break
            exited = proc.poll() is not None
            ready, _, _ = select.select([leader], [], [], 0.02 if exited else 0.1)
            if ready:
                chunk = os.read(leader, 65536)
                if not chunk:  # macOS: a command that took the terminal is gone
                    break
                out += chunk
            elif exited and not ended:  # nothing waiting, so this can't block
                os.write(follower, END)
                ended = True
    finally:
        os.close(follower)
        os.close(leader)
    return proc.wait(timeout=TIMEOUT), out.partition(END)[0]


def test_commands_honour_the_terminal_and_no_color(a11y_cli_commands, a11y_cli_skip):
    root = _root()
    commands = _commands(root, a11y_cli_commands, a11y_cli_skip)
    assert commands, "no command found in [project.scripts] or a11y_cli_commands"
    problems = []
    for name, argv in sorted(commands.items()):
        rc, out = _piped(argv, root)
        if rc != 0:
            problems.append(f"{name}: --help exit {rc}: {out[-300:]!r}")
            continue
        if ESC in out:
            problems.append(f"{name}: piped output carries an ANSI escape")
        if b"\r" in out:
            problems.append(f"{name}: piped output carries a \\r redraw")
        rc, out = _in_pty(argv, root)
        if ESC in out:
            problems.append(f"{name}: NO_COLOR under a pty still prints an escape")
    assert not problems, "\n".join(problems)
