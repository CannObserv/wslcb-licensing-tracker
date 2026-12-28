"""The drift check, held to its invariants (deploying-releases).

From gregoryfoster/skills#641, #741 (the host half), #886 (the directories)
and #894 (the sourced scripts).

Written once by deploying-releases' ``install.sh --drift``; the repo owns it
after. It needs no editing: it reads ``[tool.deploying-releases.drift]``
through the installed module's own loader, the table beside it,
``[tool.deploying-releases.not_run]``, itself, and PROJECT, SERVICE_DIR,
UNITS_DIR, GITHUB_REPO, CI_WORKFLOW and HOST_CONFIGS from
``scripts/deploy_hooks.sh`` when the repo deploys through the core. Without
one, the units are under the table's ``units_dir`` (``deploy``) and their
prefix is the drift unit's.

- ``scripts/deploy_drift.py`` is the installed module, unedited.
- The table loads.
- Every path a unit runs from the release counts, a script it runs through
  python or a shell too, and every module it runs (ported from
  CannObserv/archiver's ``tests/core/test_drift.py``), looked up where the
  repo's packages are.
- Every file a counted shell script sources from the release counts, through
  the chain. A ``source`` whose file can't be worked out (a path all in a
  variable) passes in silence, and a script that another one runs
  (``bash x.sh``) or imports is still named in ``runtime_paths`` by hand.
- Every file git tracks under a top-level directory counts, or is under a path
  ``[tool.deploying-releases.not_run]`` names, with why production never runs
  it. No unit names ``templates/`` or ``alembic/``, and one missing from
  ``runtime_paths`` would never alert. A file at the root (``alembic.ini``),
  and a script the service's own process runs from a declared directory, are
  still named in ``runtime_paths`` by hand.
- Every unit the deploy installs counts: a unit change not yet deployed is drift.
- ``<project>-drift.service`` runs the module from live as no one, reads only
  its credentials (``github-token`` too under ``auth = "token"``), is bounded,
  never retries and is sandboxed; its timer is hourly.
- ``service_dir`` is where this release root is in the repo: GitHub names
  files from the repo's root, and a wrong prefix would count nothing, an ok
  forever.
- With the core, ``repo``, ``service_dir``, ``workflow``, ``units_dir`` and
  ``host_configs`` are the hooks' GITHUB_REPO, SERVICE_DIR, CI_WORKFLOW
  (``workflow = ""`` under CI=none), UNITS_DIR and HOST_CONFIGS.
- The host half reads the units as the core does: the drift unit names the
  project, it is on live, and every ``host_configs`` file is in the release
  (one that isn't is skipped, as the core skips it, so a typo never alerts).
"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import posixpath
import re
import shlex
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "scripts" / "deploy_drift.py"
MARK_SHA = "# deploying-releases-drift-sha256: "
#: The #649 form: python exec'd by the release WorkingDirectory= resolved.
RELEASE_EXEC = """/bin/sh -c 'exec "$$(pwd -P)/.venv/bin/$$0" "$$@"'"""
#: git's mode for a submodule, whose directory is in a release, empty.
SUBMODULE = "160000"
#: A file a shell runs, by its suffix or its first line.
SHELL_SUFFIXES = (".sh", ".bash")
SHEBANG = re.compile(rb"#!.*\b(?:ba|da)?sh\b")
#: `$(…)`, with parentheses three deep. The possessive repeats (*+) keep an
#: unclosed one from being tried every way there is.
SUBSTITUTION = r"\$\((?:[^()\n]|\((?:[^()\n]|\([^()\n]*+\))*+\))*+\)"
#: What the shell expands in a word.
EXPANSION = re.compile(rf"{SUBSTITUTION}|`[^`\n]*`|\$\{{[^}}\n]*\}}|\$\w+|\$[^\w/]")
#: `. FILE` or `source FILE` where a command can start: a line's start, or after
#: a separator or a keyword. Elsewhere a lone `.` is an argument (`find . -name`).
SOURCES = re.compile(
    r"""(?:^|[;&|(){`]|\b(?:if|then|elif|else|while|until|do)\s|!\s)[ \t]*"""
    r"""(?:(?:command|builtin)[ \t]+)?(?:\.|source)[ \t]+"""
    rf"""((?:"(?:{SUBSTITUTION}|[^"\n])*+"|'[^'\n]*'|{SUBSTITUTION}|`[^`\n]*`"""
    r"""|[^\s;&|()<>`"'])+)""",
    flags=re.M,
)
#: What a scan for sources skips: a comment line, and a heredoc's body, which a
#: usage text fills with examples.
HEREDOC = re.compile(
    r"""(?m)(<<-?[ \t]*[\\"']?([A-Za-z_][\w.-]*).*\n)"""  # its line, with the end word
    r"""(?:.*\n)*?\t*\2$"""
)
COMMENT = re.compile(r"^[ \t]*#.*$", flags=re.M)


def _load():
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("deploy_drift", MODULE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # a dataclass looks its module up
    spec.loader.exec_module(module)
    return module


def _repo_top() -> Path | None:
    """The checkout's root: the release root or the nearest parent with .git."""
    return next((d for d in (ROOT, *ROOT.parents) if (d / ".git").exists()), None)


def _hooks_file() -> Path | None:
    """scripts/deploy_hooks.sh at the release root or above it, inside the repo."""
    for directory in (ROOT, *ROOT.parents):
        candidate = directory / "scripts" / "deploy_hooks.sh"
        if candidate.is_file():
            return candidate
        if (directory / ".git").exists():
            return None
    return None


def _hooks(path: Path) -> dict[str, str]:
    script = (
        'source "$1"; printf "%s\\n" "$PROJECT" "${SERVICE_DIR:-.}" "${UNITS_DIR:-deploy}" '
        '"${GITHUB_REPO:-}" "${CI_WORKFLOW:-ci.yml}" "${CI:-github}" '
        '"${HOST_CONFIGS[@]}"'
    )
    lines = subprocess.run(
        ["bash", "-c", script, "_", str(path)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    keys = ("project", "service_dir", "units_dir", "github_repo", "workflow", "ci")
    hooks = dict(zip(keys, lines[: len(keys)], strict=True))
    return {**hooks, "host_configs": lines[len(keys) :]}


def _units_dir() -> str:
    """The table's units_dir, for a repo off the core; refused tables fail below."""
    try:
        return drift.load_config(ROOT / "pyproject.toml").units_dir
    except drift.ConfigError:
        return "deploy"


drift = _load()
HOOKS_FILE = _hooks_file()
HOOKS = _hooks(HOOKS_FILE) if HOOKS_FILE else None
UNITS = ROOT / (HOOKS["units_dir"] if HOOKS else _units_dir())
if HOOKS:
    PROJECT = HOOKS["project"]
else:
    (_drift_unit,) = UNITS.glob("*-drift.service")
    PROJECT = _drift_unit.name.removesuffix("-drift.service")
LIVE = f"/srv/{PROJECT}/live"
SERVICE = UNITS / f"{PROJECT}-drift.service"
TIMER = UNITS / f"{PROJECT}-drift.timer"
#: A target's prefix on an absolute path, and what -m or a server names.
TARGET = re.compile(rf"^/srv/{re.escape(PROJECT)}/(live|dev)/")
RUNS_MODULE = re.compile(r"(?:-m |uvicorn |gunicorn )([A-Za-z_][\w.]*)")
UNIT_NAME = re.compile(
    rf"^{re.escape(PROJECT)}(\.(service|timer)|-[^/]*\.(service|timer)|@[^/]*\.service)$"
)


def config():
    return drift.load_config(ROOT / "pyproject.toml")


def units() -> list[Path]:
    return sorted(p for p in UNITS.iterdir() if p.is_file() and UNIT_NAME.match(p.name))


def directive(path: Path, key: str) -> list[str]:
    return re.findall(rf"^{key}=(.*)$", path.read_text(), flags=re.M)


def execs() -> list[tuple[str, list[str]]]:
    """Each service's Exec*= argv, past systemd's prefixes and the #649 wrapper,
    with the unit's WorkingDirectory= ("" for none)."""
    found = []
    for path in units():
        workdirs = directive(path, "WorkingDirectory")  # the last one wins
        workdir = workdirs[-1].strip().removeprefix("-") if workdirs else ""
        for line in re.findall(r"^Exec[A-Za-z]*=(.*)$", path.read_text(), flags=re.M):
            argv = shlex.split(line.lstrip("-@:+!|"))
            if argv[:2] == ["/bin/sh", "-c"]:
                argv = argv[3:]  # the script is argv[2]; the command is its $0 and $@
            if argv:
                found.append((workdir, argv))
    return found


def commands() -> list[list[str]]:
    return [argv for _, argv in execs()]


#: Per interpreter: the short options that run no file (a -c string, a -m
#: module, a shell's -s stdin), the short ones that take a value, and the long
#: ones that take the next word.
INTERPRETERS = {
    "python": ("cm", "WX", ("--check-hash-based-pycs",)),
    "shell": ("cs", "oO", ("--rcfile", "--init-file")),
}


def _interpreter(word: str) -> str | None:
    name = Path(word).name
    if re.fullmatch(r"python[0-9.]*", name):
        return "python"
    return "shell" if name in ("sh", "bash", "dash") else None


def _script(argv: list[str]) -> str | None:
    """The file python or a shell runs: the first word past its options, read
    cluster by cluster (replicator's `bash -ec` runs a string, no file)."""
    kind = _interpreter(argv[0])
    if kind is None:
        return None
    stops, takes_value, long_values = INTERPRETERS[kind]
    words = iter(argv[1:])
    for word in words:
        if word == "--" or (word == "-" and kind == "shell"):
            return next(words, None)  # a shell reads a lone - as --
        if word.startswith("--"):
            if word in long_values:
                next(words, None)
            continue
        if len(word) < 2 or word[0] not in "-+":
            return None if word == "-" else word  # python's - is stdin
        for i, flag in enumerate(word[1:], 2):
            if flag in stops:
                return None
            if flag not in takes_value:
                continue
            if kind == "shell":
                next(words, None)  # each -o takes a word, wherever it sits
                continue
            if i == len(word):
                next(words, None)  # -W value; -Wvalue holds its own
            break
    return None


def _table(directory: Path, *keys: str) -> dict:
    """A table of *directory*'s pyproject.toml; empty when either isn't there."""
    path = directory / "pyproject.toml"
    table = tomllib.loads(path.read_text()) if path.is_file() else {}
    for key in keys:
        table = table.get(key, {})
    return table


def not_run() -> dict[str, str]:
    """What production never runs: a path in the release, and why."""
    table = _table(ROOT, "tool", "deploying-releases", "not_run")
    return {path.strip("/"): why for path, why in table.items()}


def tracked() -> list[tuple[str, str]]:
    """What a release has: the mode and path of each file git tracks, as
    ``git archive`` takes them."""
    if _repo_top() is None:
        pytest.skip("not in a git checkout: nothing lists the release's files")
    # A commit hook's GIT_DIR and GIT_INDEX_FILE may name another repo.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    listed = subprocess.run(
        ["git", "ls-files", "--stage", "-z"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        check=False,  # the assert below says why it failed
        encoding="utf-8",
        errors="surrogateescape",
    )
    assert listed.returncode == 0, f"git ls-files: {listed.stderr}"
    entries = [e.split("\t", 1) for e in listed.stdout.split("\0") if e]
    return [(meta.split(" ", 1)[0], path) for meta, path in entries]


def in_directories() -> list[str]:
    """Every path a release has under a top-level directory. A submodule is the
    one path GitHub names its bump by."""
    return [path for mode, path in tracked() if "/" in path or mode == SUBMODULE]


def under(path: str, directory: str) -> bool:
    return path == directory or path.startswith(f"{directory}/")


def is_shell(path: str) -> bool:
    file = ROOT / path
    if not file.is_file():  # a link to nothing, or a file deleted since
        return False
    if path.endswith(SHELL_SUFFIXES):
        return True
    with file.open("rb") as f:
        return SHEBANG.match(f.readline(200)) is not None


def sourced(text: str) -> list[str]:
    """Each file the shell script *text* sources, as written, its quotes dropped.
    It isn't a parser: a line inside a string can read as a source, and matters
    only when it names a file in the release."""
    code = HEREDOC.sub(r"\1", COMMENT.sub("", text))  # a comment may name one
    return [re.sub("[\"']", "", word) for word in SOURCES.findall(code)]


def source_file(script: str, word: str, files: set[str]) -> str | None:
    """The one of *files* that *script* names as *word*, or None when that can't
    be worked out. A path after one expansion (``${HERE}/x.sh``) is looked up in
    the script's own directory, then in each one above it. A literal path is
    looked up in the release's root first, where a unit starts a script."""
    word = TARGET.sub("", word)
    parts = EXPANSION.split(word)
    above = [d.as_posix() for d in Path(script).parents]
    if len(parts) == 2 and not parts[0] and parts[1].startswith("/"):
        word = parts[1].lstrip("/")
    elif len(parts) == 1:
        above = [above[-1], *above[:-1]]
    else:
        return None
    paths = (posixpath.normpath(posixpath.join(d, word)) for d in above)
    return next((p for p in paths if p in files), None)


def package_roots() -> list[str]:
    """Where a unit's module can be, the first that holds it winning: the
    release's root, src/ and the parents of hatch's packages, then the same of
    each uv workspace member."""
    members = _table(ROOT, "tool", "uv", "workspace").get("members", [])
    projects = [d for m in members for d in sorted(ROOT.glob(m)) if d.is_dir()]
    roots = []
    for project in (ROOT, *projects):
        wheel = _table(project, "tool", "hatch", "build", "targets", "wheel")
        packages = [posixpath.dirname(p) for p in wheel.get("packages", [])]
        for sub in ("", "src", *packages):
            path = posixpath.join(project.relative_to(ROOT).as_posix(), sub)
            roots.append(posixpath.normpath(path))
    return list(dict.fromkeys(roots))


def module_files(module: str) -> list[str]:
    """The files -m or a server loads *module* from, relative to the release."""
    name = module.replace(".", "/")
    for root in package_roots():
        paths = [
            posixpath.normpath(posixpath.join(root, name + end))
            for end in (".py", "/__init__.py", "/__main__.py")
        ]
        if found := [p for p in paths if (ROOT / p).is_file()]:
            return found
    return []


def test_the_module_is_unedited():
    text = MODULE.read_text()
    match = re.search(rf"^{re.escape(MARK_SHA)}(\w+)$", text, flags=re.M)
    assert match, "scripts/deploy_drift.py has no marker: run install.sh --drift"
    zeroed = text.replace(match.group(0), MARK_SHA + "0" * 64, 1)
    assert hashlib.sha256(zeroed.encode()).hexdigest() == match.group(1), (
        "scripts/deploy_drift.py was edited by hand. Raise the change on "
        "gregoryfoster/skills, then reinstall it with install.sh --drift"
    )


def test_the_table_loads():
    assert config().repo


def test_every_path_a_unit_runs_from_the_release_counts():
    """A unit's executable under the release runs from it, and so does a script
    python or a shell runs from it (#750): a change there that was never
    deployed is drift. .venv/ is built from pyproject.toml and uv.lock, which
    always count. A relative script is the unit's WorkingDirectory='s; one
    outside the release never changes with it, and one systemd or the shell
    expands (% or $) is not read."""
    executed = set()
    for workdir, argv in execs():
        under = argv[0].startswith((f"{LIVE}/", f"/srv/{PROJECT}/dev/"))
        if under and "/.venv/" not in argv[0]:
            executed.add(argv[0].split("/", 4)[4])
        script = _script(argv)
        if not script or "%" in script or "$" in script:
            continue
        path = posixpath.normpath(posixpath.join(workdir or "/", script))
        if TARGET.match(path):
            executed.add(TARGET.sub("", path))
    assert "scripts/deploy_drift.py" in executed, "the scan found nothing"
    assert [p for p in sorted(executed) if not config().counts(p)] == []


def test_every_module_a_unit_runs_counts():
    modules = set()
    for argv in commands():
        modules |= set(RUNS_MODULE.findall(" ".join(argv)))
    found = {m: module_files(m) for m in sorted(modules)}
    nowhere = [m for m, paths in found.items() if not paths]
    assert nowhere == [], f"in none of {package_roots()}"
    paths = [p for paths in found.values() for p in paths]
    assert [p for p in paths if not config().counts(p)] == []


def test_every_script_a_counted_script_sources_counts():
    """No unit names it, and a ``not_run`` entry over it is wrong: production
    runs it whenever it runs the script that sources it (#894)."""
    table = config()
    files = {path for mode, path in tracked() if mode != SUBMODULE}
    queue = [path for path in sorted(files) if table.counts(path) and is_shell(path)]
    seen, uncounted = set(queue), {}
    for script in queue:  # grows: a sourced file is read in its turn
        text = (ROOT / script).read_text(encoding="utf-8", errors="replace")
        for word in sourced(text):
            path = source_file(script, word, files)
            if path is None:
                continue
            if not table.counts(path):
                uncounted.setdefault(path, script)
            if path not in seen and (ROOT / path).is_file():
                seen.add(path)
                queue.append(path)
    assert uncounted == {}, (
        "each is sourced by the script beside it, so production runs it: "
        "runtime_paths must count it, whatever not_run says"
    )


def test_every_directory_in_the_release_counts_or_is_declared():
    """No unit names what the app opens for itself (templates/, static/,
    alembic/), so each directory gets a decision (#886). A pattern that counts
    part of one settles that part alone."""
    table, declared = config(), not_run()
    undecided = [
        path
        for path in in_directories()
        if not table.counts(path) and not any(under(path, d) for d in declared)
    ]
    tops = sorted({path.split("/", 1)[0] + "/" for path in undecided})
    assert undecided == [], (
        f"{', '.join(tops)}: does production run it? Then runtime_paths counts "
        "it, or a merge there never deployed never alerts. If not, name it in "
        "pyproject.toml's [tool.deploying-releases.not_run], with why"
    )


def test_every_not_run_entry_says_why_and_excuses_something():
    """A stale entry would excuse the next directory of its name, unasked."""
    table, declared = config(), not_run()
    said = [d for d, why in declared.items() if isinstance(why, str) and why.strip()]
    unsaid = sorted(set(declared) - set(said))
    assert unsaid == [], 'each entry is "<path>" = "<why>", its path quoted'
    uncounted = [p for p in in_directories() if not table.counts(p)]
    stale = [d for d in declared if not any(under(p, d) for p in uncounted)]
    assert stale == [], "not in the release, or runtime_paths counts all of it"


def test_every_unit_the_deploy_installs_counts():
    base = UNITS.relative_to(ROOT).as_posix()
    paths = [f"{base}/{p.name}" for p in units()]
    assert [p for p in paths if not config().counts(p)] == []


def test_the_service_runs_the_module_from_live_as_no_one():
    """No account to hold anything: the release is world-readable, REVISION is 444."""
    assert directive(SERVICE, "Type") == ["oneshot"]
    assert directive(SERVICE, "DynamicUser") == ["yes"]
    assert directive(SERVICE, "User") == [] and directive(SERVICE, "Group") == []
    assert directive(SERVICE, "WorkingDirectory") == [LIVE]
    (exec_start,) = directive(SERVICE, "ExecStart")
    assert exec_start == f"{RELEASE_EXEC} python scripts/deploy_drift.py"


def test_the_service_reads_only_its_credentials():
    """The co-status key, and a private repo's token, each through
    LoadCredential= with an empty fallback: the check then says what is missing."""
    assert directive(SERVICE, "EnvironmentFile") == []
    loaded = directive(SERVICE, "LoadCredential")
    fallbacks = directive(SERVICE, "SetCredential")
    assert f"status-checkin-key:/etc/{PROJECT}/status-checkin.key" in loaded
    assert "status-checkin-key:\\n" in fallbacks
    if config().auth == "token":
        assert [c for c in loaded if c.startswith("github-token:")], (
            'auth = "token": LoadCredential=github-token, or the check refuses to start'
        )
        assert "github-token:\\n" in fallbacks


def test_the_service_bounds_its_run_and_never_retries():
    """No GitHub call starts past its deadline, then one check-in; the next hour retries."""
    (value,) = directive(SERVICE, "TimeoutStartSec")
    floor = sum(
        (
            drift.CHECK_TIMEOUT_SECONDS,
            drift.REQUEST_TIMEOUT_SECONDS,
            drift.CHECKIN_TIMEOUT_SECONDS,
        )
    )
    assert value.isdigit() and floor <= int(value) < 3600
    assert directive(SERVICE, "Restart") == []


@pytest.mark.parametrize(
    "line",
    [
        "NoNewPrivileges=yes",
        "PrivateTmp=yes",
        "ProtectSystem=strict",
        "ProtectHome=yes",
    ],
)
def test_the_service_is_sandboxed(line):
    assert line in SERVICE.read_text().splitlines()


def test_the_timer_is_hourly():
    """The monitor expects a check-in an hour: one missed run absorbed, two alarm."""
    assert directive(TIMER, "Unit") == [SERVICE.name]
    assert directive(TIMER, "OnUnitActiveSec") == ["1h"]
    assert directive(TIMER, "OnBootSec")
    assert directive(TIMER, "WantedBy") == ["timers.target"]


def test_the_service_dir_is_where_the_release_root_is():
    top = _repo_top()
    if top is None:
        pytest.skip("not in a git checkout: no repo root to place the release in")
    where = ROOT.relative_to(top).as_posix()
    assert (config().service_dir or ".") == where, (
        f'service_dir = "{where}": GitHub names files from the repo root, and '
        "a wrong prefix counts nothing"
    )


def test_the_table_agrees_with_the_hooks():
    if HOOKS is None:
        pytest.skip("no scripts/deploy_hooks.sh: this repo deploys without the core")
    assert (HOOKS_FILE.parents[1] / HOOKS["service_dir"]).resolve() == ROOT, (
        "the drift check's release root is not the hooks' SERVICE_DIR"
    )
    if HOOKS["github_repo"]:
        assert config().repo == HOOKS["github_repo"], "repo and GITHUB_REPO differ"
    want = "" if HOOKS["ci"] == "none" else HOOKS["workflow"]
    assert config().workflow == want, (
        'workflow and CI_WORKFLOW differ (workflow = "" under CI=none)'
    )
    assert config().units_dir == HOOKS["units_dir"], "units_dir and UNITS_DIR differ"
    configs = ["=".join(pair) for pair in config().host_configs]
    assert configs == HOOKS["host_configs"], "host_configs and HOST_CONFIGS differ"


def test_the_drift_unit_names_the_project():
    """The host half takes the units' prefix from the one <project>-drift.service."""
    assert drift.project_of(UNITS) == PROJECT


def test_the_drift_unit_is_on_live_as_the_core_reads_it():
    live = drift.live_units(UNITS, PROJECT, f"/srv/{PROJECT}") or []
    assert SERVICE.name in live, "the host half would compare no unit"


def test_every_host_config_is_in_the_release():
    """The core skips an entry whose file is missing, and so does the check."""
    missing = [rel for rel, _ in config().host_configs if not (UNITS / rel).is_file()]
    assert missing == [], f"not under {UNITS.relative_to(ROOT).as_posix()}/"
