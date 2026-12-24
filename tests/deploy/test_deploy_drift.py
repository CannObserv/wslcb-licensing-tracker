"""The drift check, held to its invariants (deploying-releases).

From gregoryfoster/skills#641 and, for the host half, #741.

Written once by deploying-releases' ``install.sh --drift``; the repo owns it
after. One edit here: its modules are under ``src/`` (#297). It reads
``[tool.deploying-releases.drift]`` through the installed module's own loader,
and PROJECT, SERVICE_DIR, UNITS_DIR, GITHUB_REPO, CI_WORKFLOW and HOST_CONFIGS from
``scripts/deploy_hooks.sh`` when the repo deploys through the core. Without
one, the units are under the table's ``units_dir`` (``deploy``) and their
prefix is the drift unit's.

- ``scripts/deploy_drift.py`` is the installed module, unedited.
- The table loads.
- Every path a unit runs from the release counts, a script it runs through
  python or a shell too, and every module it runs (ported from
  CannObserv/archiver's ``tests/core/test_drift.py``): a runtime directory
  missing from ``runtime_paths`` would otherwise never alert. A script the
  service's own process runs is no unit's: ``runtime_paths`` names it by hand.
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
import posixpath
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "scripts" / "deploy_drift.py"
MARK_SHA = "# deploying-releases-drift-sha256: "
#: The #649 form: python exec'd by the release WorkingDirectory= resolved.
RELEASE_EXEC = """/bin/sh -c 'exec "$$(pwd -P)/.venv/bin/$$0" "$$@"'"""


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
    # This repo's edit: its package is under src/ (#297).
    paths = [f"src/{m.replace('.', '/')}.py" for m in sorted(modules)]
    assert [p for p in paths if not (ROOT / p).is_file()] == []
    assert [p for p in paths if not config().counts(p)] == []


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
