# scripts/deploy_drift.py — the release deploy's drift check (deploying-releases).
# deploying-releases-drift: version 5
# deploying-releases-drift-sha256: dc4622972abc929bb2dc93494cb855f171ed6cf157fe471da3a780d61b10d7e2
"""Does live lag origin/main in code that runs, or the host the live release?
The drift check (gregoryfoster/skills#641, #741).

Once a repo deploys from releases, a merge changes nothing a unit runs until
``scripts/deploy.sh`` does. Hourly, from ``<project>-drift.timer``, this asks
GitHub how far the live release's ``REVISION`` is behind ``main``, and checks in
to a co-status monitor:

- **ok** while live is ``main``, behind only in paths that never run, or behind
  in code for no longer than the grace;
- **alert** once code has waited longer than that since the push that brought
  it, naming ``main``'s CI result; and at once when live is not on ``main``, or
  is unstamped. Every alert carries ``metadata.fault``, its kind;
- **nothing** when GitHub cannot say and the host matches. A long outage goes
  silent, and the monitor's own grace turns that into ``missing``: never a
  false ok.

**The host half** (#741, version 2) reads files, never GitHub or the bus. It
compares the host with the live release, by a copy of the core's own rules
(``is_unit_name``, ``units_of``, ``workdir_of``, ``target_of``, ``units_for``
and the ``HOST_CONFIGS`` half of ``compare_host_configs``), which
gregoryfoster/skills holds equal to the core's bash by a differential test:

- an ``unproved`` fault (version 5, #925) while the core's ``live.unproved``
  stands: its last deploy there was interrupted, failed with nothing good to go
  back to, or was ``--no-restart``, so live names a build its services may not
  run. A core older than version 4 leaves no mark. Dev's is not read;
- a ``unit`` fault for a live unit that is not installed, differs, or carries a
  drop-in the release doesn't own (``systemctl edit`` leaves the unit
  byte-identical). A dev unit runs another build, so it is never compared;
- a ``host_config`` fault for a ``host_configs`` file that is missing, differs
  or can't be read at its destination: installed by hand, in a window;
- a unit installed but in no release is named in the body, never a fault.

One check-in carries one key, so the kinds take an order, highest first:
``unstamped``, ``off_main``, ``unproved``, ``unit``, ``lag``, ``host_config``.
The body names every finding, and a host finding is sent when GitHub is silent
too.

Installed by deploying-releases' ``install.sh --drift`` and never edited here:
an upgrade is a reviewable diff. Seeded from CannObserv/broker's
``src/broker/drift.py`` at ``ed8d138eb627`` (itself from processor's and
status's, status#12), with broker's ``checkin`` and ``revision`` folded in, so
it is one stdlib-only file. The clock starts at the push, never the commit: a
CI run's ``created_at`` is when its push landed.

**The inputs** are ``pyproject.toml``'s ``[tool.deploying-releases.drift]``,
read beside this file, so in the release itself (decision C1):

- ``repo``: ``<owner>/<name>``;
- ``runtime_paths``: patterns of what a release runs, relative to the release
  root, matched with ``fnmatchcase`` (``*`` crosses ``/``). ``pyproject.toml``
  and ``uv.lock`` always count: the release's venv is built from them;
- ``service_dir``: where the release root is in the repo, the core's
  ``SERVICE_DIR`` (``.``). GitHub names files from the repo's root, so a file
  outside it never runs;
- ``grace`` (``"8h"``, or minutes, ``"90m"``), ``monitor`` (the co-status
  monitor's ULID), ``checkin_url`` (co-status's monitors base), ``auth``
  (``anonymous`` or ``token``), ``workflow`` (``ci.yml``; ``""`` for a repo with
  no CI, whose pushes are then dated by their commits);
- ``units_dir`` (``deploy``), the core's ``UNITS_DIR``, under the release root;
  the units' prefix is its ``<project>-drift.service``'s;
- ``host_configs``: the core's ``HOST_CONFIGS``, ``"<file>=<installed path>"``
  with the file under ``units_dir`` and the path absolute.

**GitHub's budget** (decision C3). A public repo is read anonymously: 60
requests an hour per address, shared with the deploy's CI gate. A run costs 1
in sync or behind in docs, 2 behind in code, and at most 2 + ``WALK_LIMIT``
past the grace. A private repo needs ``auth = "token"`` and a read-only token
through ``LoadCredential=github-token``, or the check refuses to start (exit
2) before any request. Anonymously, GitHub answers 404 for a private repo, and
a 404 on live's commit reads as live off ``main``, an alert: so a 404 is
checked against the repo itself first, and a repo GitHub won't show is silence.

**The clock** (version 3, #787) is named in ``variables.clock`` and the record:
``measured``, the push known to have brought code; ``within_grace``, a push
inside the grace, never walked to one that counts, so the verdict is ok either
way; ``walk_limit``, the first push past :data:`WALK_LIMIT`, which the body
says brought the code at that push "or later"; ``""``, no clock.

**A bug in the host half** (version 2, #741) is caught: its traceback goes to
an ``unexpected host check`` record. GitHub's alert is still sent, its body
followed by the host failure; with no alert, the run is silence. Since version
4 (#795) the rebuild keeps ``live``, ``main`` and ``clock`` as GitHub settled
them, and a silence keeps GitHub's body before the failure, so an unstamped
alert still sends ``live: unknown``, never the raw ``REVISION``; the record's
``revision`` stays the raw value.

Exit 0 when co-status took the check-in, ok or alert; 1 when there was none
to send (GitHub silent and the host matching, a bug in the host half with no
alert from GitHub, no monitor, no key) or co-status refused it; 2 when it
refused to start (the table, the interpreter, a missing token). One ``drift
check`` record per run on stdout, a JSON line with ``revision`` (live's, as
read), ``main``, ``kind``, ``body``, ``clock``, ``host`` (every host finding)
and ``checkin``; an answer of an unexpected shape adds an ``unexpected answer``
record before it, with its traceback.
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import fnmatch
import http.client
import json
import os
import re
import sys
import time
import traceback
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

try:
    import tomllib
except ModuleNotFoundError:  # Python < 3.11: refused by name in main()
    tomllib = None

#: The release root: this file is its ``scripts/deploy_drift.py``.
RELEASE = Path(__file__).resolve().parents[1]
#: Every host path is read under this: "/" on a host, a test's tree in a test
#: (the core's ``HOST``).
HOST = Path("/")
#: Where the core installs units, under :data:`HOST`.
UNIT_DIR = "etc/systemd/system"
#: Where a unit's drop-ins are written: ``systemctl edit`` (``etc/...``),
#: ``set-property`` (``.control``), either with ``--runtime`` (``run/...``),
#: and the administrator's own (``usr/local/lib``). ``/usr/lib``'s,
#: ``/run/systemd/transient`` and type-wide ones (``service.d/``) are never the
#: project's.
DROP_IN_DIRS = (
    "etc/systemd/system",
    "etc/systemd/system.control",
    "run/systemd/system",
    "run/systemd/system.control",
    "usr/local/lib/systemd/system",
)
#: A destination the unit's ``ProtectHome=yes`` hides, whatever its mode.
HIDDEN_HOMES = ("/home/", "/root/", "/run/user/")
GITHUB_API = "https://api.github.com"
DEV = "dev"
UNKNOWN = "unknown"
#: The release's venv is built from these, so a change to either changes what runs.
VENV_INPUTS = ("pyproject.toml", "uv.lock")
#: At most this many extra compares to find the push that brought code. Past
#: it, the first push left unchecked starts the clock: the earliest the code
#: can have come, so an alert sooner, never later (status CR 1). The body says
#: so, "or later", and ``clock`` is ``walk_limit`` (#787).
WALK_LIMIT = 8
#: No call to GitHub starts past this. Each call is bounded per socket operation
#: by ``REQUEST_TIMEOUT_SECONDS`` (urllib's timeout is per read, not per
#: request). The hard stop is the unit's ``TimeoutStartSec=``; a kill there
#: sends no check-in: silence, never a false ok.
CHECK_TIMEOUT_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 10.0
CHECKIN_TIMEOUT_SECONDS = 10.0
#: GitHub lists at most this many files in a compare; a list this long may be
#: cut short, and what was cut could be anything.
COMPARE_FILES_LIMIT = 300
#: The ``LoadCredential=`` names the units give the key and the token.
CHECKIN_KEY = "status-checkin-key"
GITHUB_TOKEN = "github-token"

DEFAULT_GRACE = "8h"
#: co-status on the tailnet. The monitor alarms on the *absence* of check-ins,
#: so a wrong destination inverts it rather than degrading it: check-ins land
#: where nothing alarms, and a healthy repo reads as dead. Override it only
#: in the committed table, never per host.
DEFAULT_CHECKIN_URL = "http://status:9000/api/v1/monitors"

_REPO = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9._-]+")
_GRACE = re.compile(r"([1-9][0-9]*)([hm])")
#: A ULID, as co-status mints: a path segment, so nothing else is let through.
_MONITOR = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}")
_WORKFLOW = re.compile(r"[A-Za-z0-9._-]+\.ya?ml")
_CHECKIN_URL = re.compile(r"https?://[^\s/?#]+(/[^\s?#]*)?")
#: What a REVISION holds when it names a commit: deploy.sh writes 12 hex digits.
_BUILD = re.compile(r"[0-9a-f]{7,40}")
#: One token of printable ASCII: a key or a token. Anything else is a bad paste,
#: refused before http.client sees it, since its refusal would quote the value.
_SECRET = re.compile(r"[\x21-\x7e]+")

#: ``silent`` sends no check-in; ``ok`` sends ``ok``; every other kind an ``alert``.
Kind = Literal[
    "ok",
    "lag",
    "off_main",
    "unstamped",
    "unproved",
    "unit",
    "host_config",
    "test",
    "silent",
]
#: The kinds the host half finds.
HostKind = Literal["unproved", "unit", "host_config"]
#: One check-in carries one fault, so the kinds take this order, highest first
#: (#741 decision 2).
PRECEDENCE = ("unstamped", "off_main", "unproved", "unit", "lag", "host_config")
Get = Callable[[str], Mapping]
#: How the clock's push was found (#787); ``""`` for a verdict with no clock.
Clock = Literal["measured", "within_grace", "walk_limit", ""]


class ConfigError(Exception):
    """``[tool.deploying-releases.drift]`` is missing, or one of its values is wrong."""


@dataclass(frozen=True)
class Config:
    """The repo's inputs, from its ``pyproject.toml``."""

    repo: str
    runtime_paths: tuple[str, ...]
    grace: timedelta = timedelta(hours=8)
    monitor: str = ""
    checkin_url: str = DEFAULT_CHECKIN_URL
    auth: Literal["anonymous", "token"] = "anonymous"
    workflow: str = "ci.yml"
    service_dir: str = ""
    units_dir: str = "deploy"
    host_configs: tuple[tuple[str, str], ...] = ()

    def counts(self, path: str) -> bool:
        """Whether a change to *path*, relative to the release root, changes what runs."""
        if not path:
            return False
        if path in VENV_INPUTS:
            return True
        return any(fnmatch.fnmatchcase(path, p) for p in self.runtime_paths)

    def counts_in_repo(self, path: str) -> bool:
        """Whether a change to *path*, as GitHub names it from the repo's root, counts."""
        if not self.service_dir:
            return self.counts(path)
        prefix = f"{self.service_dir}/"
        return path.startswith(prefix) and self.counts(path.removeprefix(prefix))

    @property
    def runs_path(self) -> str:
        """CI's push runs on main, newest first: when each push landed."""
        return f"actions/workflows/{self.workflow}/runs?event=push&branch=main&per_page=100"


def parse_config(table: Mapping) -> Config:
    """A :class:`Config` from the table's values; :class:`ConfigError` names each wrong one."""
    known = {
        "repo",
        "runtime_paths",
        "grace",
        "monitor",
        "checkin_url",
        "auth",
        "workflow",
        "service_dir",
        "units_dir",
        "host_configs",
    }
    errors = [f"unknown key {k!r}" for k in sorted(set(table) - known)]
    repo = table.get("repo")
    if not (isinstance(repo, str) and _REPO.fullmatch(repo)):
        errors.append("repo must be <owner>/<name>")
    paths = table.get("runtime_paths")
    if not (
        isinstance(paths, list)
        and paths
        and all(isinstance(p, str) and p and not p.startswith("/") for p in paths)
    ):
        errors.append("runtime_paths must be a list of relative path patterns")
    grace = table.get("grace", DEFAULT_GRACE)
    found = _GRACE.fullmatch(grace) if isinstance(grace, str) else None
    if found is None:
        errors.append('grace must be hours or minutes, as "8h" or "90m"')
    monitor = table.get("monitor", "")
    if not (
        isinstance(monitor, str) and (monitor == "" or _MONITOR.fullmatch(monitor))
    ):
        errors.append("monitor must be a co-status monitor id (a ULID)")
    url = table.get("checkin_url", DEFAULT_CHECKIN_URL)
    if not (isinstance(url, str) and _CHECKIN_URL.fullmatch(url)):
        errors.append("checkin_url must be an http(s) URL")
    auth = table.get("auth", "anonymous")
    if auth not in ("anonymous", "token"):
        errors.append('auth must be "anonymous" or "token"')
    workflow = table.get("workflow", "ci.yml")
    if not (
        isinstance(workflow, str) and (workflow == "" or _WORKFLOW.fullmatch(workflow))
    ):
        errors.append(
            'workflow must be a workflow file name, as ci.yml, or "" for no CI'
        )
    service_dir = table.get("service_dir", ".")
    parts = service_dir.strip("/").split("/") if isinstance(service_dir, str) else [""]
    if not (service_dir == "." or all(p and p not in (".", "..") for p in parts)):
        errors.append("service_dir must be . or a relative path inside the repo")
    units_dir = table.get("units_dir", "deploy")
    if not _inside(units_dir):
        errors.append("units_dir must be a relative path inside the release")
    host_configs = _host_configs(table.get("host_configs", []))
    if host_configs is None:
        errors.append(
            'host_configs must be a list of "<file>=<installed path>", the file '
            "under units_dir and the path absolute, as the core's HOST_CONFIGS, "
            "and none under /home, /root or /run/user, which the unit can't read"
        )
    if errors:
        raise ConfigError("; ".join(errors))
    number, unit = int(found.group(1)), found.group(2)
    return Config(
        repo=repo,
        runtime_paths=tuple(paths),
        grace=timedelta(hours=number) if unit == "h" else timedelta(minutes=number),
        monitor=monitor,
        checkin_url=url.rstrip("/"),
        auth=auth,
        workflow=workflow,
        service_dir="" if service_dir == "." else "/".join(parts),
        units_dir=units_dir.strip("/"),
        host_configs=host_configs,
    )


def _inside(value: object) -> bool:
    """Whether *value* is a relative path that stays where it starts."""
    if not isinstance(value, str) or not value or value.startswith("/"):
        return False
    return all(p not in ("", ".", "..") for p in value.rstrip("/").split("/"))


def _host_configs(value: object) -> tuple[tuple[str, str], ...] | None:
    """The core's ``"<file>=<installed path>"`` pairs, split at the first ``=``."""
    if not isinstance(value, list) or not all(isinstance(e, str) for e in value):
        return None
    pairs = tuple(tuple(e.split("=", 1)) for e in value)
    ok = all(
        len(p) == 2
        and _inside(p[0])
        and p[1].startswith("/")
        and ".." not in p[1].split("/")
        and not p[1].startswith(HIDDEN_HOMES)
        for p in pairs
    )
    return pairs if ok else None


def load_config(pyproject: Path) -> Config:
    """The table from *pyproject*; :class:`ConfigError` when it can't be read or is wrong."""
    if tomllib is None:
        raise ConfigError(
            f"Python {sys.version.split()[0]} has no tomllib: 3.11 or later"
        )
    try:
        with pyproject.open("rb") as handle:
            data = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"cannot read {pyproject.name}: {exc}") from None
    table = data.get("tool", {}).get("deploying-releases", {}).get("drift")
    if not isinstance(table, dict):
        raise ConfigError(
            f"{pyproject.name} has no [tool.deploying-releases.drift] table"
        )
    return parse_config(table)


@dataclass(frozen=True)
class Verdict:
    """What to tell the monitor, and the variables its templates render."""

    kind: Kind
    body: str
    live: str
    main: str = "unknown"
    #: Every host finding, the fault's or not: the body names them too.
    host: tuple[str, ...] = ()
    #: How the clock's push was found, so a template need not parse the body.
    clock: Clock = ""

    @property
    def status(self) -> Literal["ok", "alert"] | None:
        """The check-in's ``status``; ``None``: send none."""
        if self.kind == "silent":
            return None
        return "ok" if self.kind == "ok" else "alert"

    def variables(self) -> dict[str, str]:
        """Every variable on every check-in: the templates render under StrictUndefined."""
        return {
            "kind": self.kind,
            "live": self.live,
            "main": self.main,
            "body": self.body,
            "host": "; ".join(self.host),
            "clock": self.clock,
        }

    def metadata(self) -> dict[str, str] | None:
        """``fault``, the one value co-status compares, on an alert; none on an ok."""
        return {"fault": self.kind} if self.status == "alert" else None


@dataclass(frozen=True)
class Push:
    """A push to ``main``: its newest commit, and when it landed."""

    sha: str
    at: datetime


def diff_counts(compare: Mapping, config: Config) -> bool:
    """Whether a GitHub compare touches a path that counts, or may.

    A rename counts by either name: a file moved out of a runtime path left the
    release (status#26). GitHub omits ``previous_filename`` for anything else.
    """
    files = compare.get("files")
    if files is None or len(files) >= COMPARE_FILES_LIMIT:
        return True
    if len(compare["commits"]) < compare["total_commits"]:
        return True
    return any(
        config.counts_in_repo(f["filename"])
        or config.counts_in_repo(f.get("previous_filename") or "")
        for f in files
    )


def unstamped(live: str) -> str | None:
    """Why *live* names no commit, or ``None`` when it does."""
    if live == DEV:
        return "dev: its release has no REVISION"
    if live == UNKNOWN:
        return "unknown: its REVISION is unreadable or empty"
    if not _BUILD.fullmatch(live):
        return f"{live[:40]!r}: its REVISION is not a commit id"
    return None


def first_look(live: str, compare: Mapping, config: Config) -> Verdict | None:
    """The verdict from ``compare/<live>...main`` alone, or ``None`` if it needs the clock.

    An unstamped release sends ``live: unknown``, as co-status's contract spells
    it (CannObserv/status#51); the body says which.
    """
    why = unstamped(live)
    if why is not None:
        return Verdict("unstamped", f"live is unstamped ({why})", UNKNOWN)
    status = compare["status"]
    if status == "identical":
        return Verdict("ok", f"live {live} is main", live, live)
    main = _main(compare)
    if status != "ahead":
        return Verdict(
            "off_main", f"live {live} is not on main (GitHub: {status})", live, main
        )
    if not diff_counts(compare, config):
        return Verdict("ok", f"{_ahead(live, compare)}, none that runs", live, main)
    return None


def pushes(compare: Mapping, runs: Mapping | None) -> list[Push]:
    """The pushes to ``main`` since live, oldest first, from CI's push runs.

    With no CI (*runs* ``None``), every commit is dated by its own commit date,
    which is no later than its push: an alert sooner, never later.

    GitHub runs CI once per push, on its newest commit. A ``main`` with no run
    (a workflow's ``GITHUB_TOKEN`` push, or ``[skip ci]``) falls back to its
    commit date, the only clock left, but no earlier than any push under it: it
    landed after them, and the walk needs ``main``'s push last (status CR 10).
    """
    undeployed = {c["sha"] for c in compare["commits"]}
    landed: dict[str, datetime] = {}
    if runs is None:
        latest = None
        for c in compare["commits"]:
            at = _parse(c["commit"]["committer"]["date"])
            latest = at if latest is None else max(latest, at)
            landed[c["sha"]] = latest
        return sorted((Push(s, at) for s, at in landed.items()), key=lambda p: p.at)
    for run in runs["workflow_runs"]:
        if run["event"] != "push" or run["head_branch"] != "main":
            continue
        if run["head_sha"] not in undeployed:
            continue
        at = _parse(run["created_at"])
        landed[run["head_sha"]] = min(at, landed.get(run["head_sha"], at))
    tip = compare["commits"][-1]
    if tip["sha"] not in landed:
        committed = _parse(tip["commit"]["committer"]["date"])
        landed[tip["sha"]] = max([committed, *landed.values()])
    return sorted((Push(s, at) for s, at in landed.items()), key=lambda p: p.at)


def tip_ci(runs: Mapping | None, tip: str) -> str:
    """``main``'s CI result: its newest push run's conclusion, else its status."""
    if runs is None:
        return "no CI"
    mine = [
        r
        for r in runs["workflow_runs"]
        if r["head_sha"] == tip and r["event"] == "push" and r["head_branch"] == "main"
    ]
    if not mine:
        return "no run"
    newest = max(mine, key=lambda r: r["created_at"])
    if newest["status"] != "completed":
        return newest["status"]
    return newest["conclusion"] or "nothing"


def lagging(
    live: str,
    compare: Mapping,
    since: Push,
    *,
    ci: str,
    now: datetime,
    grace: timedelta,
    clock: Clock,
) -> Verdict:
    """The verdict for live behind in code, the clock started at the push *since*.

    Within the grace nothing is walked, so *since* is the oldest push since live,
    which may be docs only: the body names the clock, never "the code since"
    (status CR 4). Past the walk limit, the code came with *since* or later, and
    the body says so: its age is the most the code can have waited (#787).
    """
    age = now - since.at
    hour = timedelta(hours=1)
    bound = clock == "walk_limit"
    body = (
        f"{_ahead(live, compare)}, the clock started at the push of {_stamp(since.at)}"
        f"{' or later' if bound else ''} ({age / hour:.1f} h ago; grace {grace / hour:g} h"
        f"{f'; walk limit {WALK_LIMIT} reached' if bound else ''})"
    )
    main = _main(compare)
    if age <= grace:
        return Verdict("ok", body, live, main, clock=clock)
    body = f"{body}. main's CI: {ci} - {_remedy(ci)}"
    return Verdict("lag", body, live, main, clock=clock)


def _remedy(ci: str) -> str:
    if ci in ("success", "no CI"):
        return "scripts/deploy.sh"
    if ci == "no run":
        # A workflow's push never gets one, and deploy.sh refuses it at once.
        return "scripts/deploy.sh <sha12>, the newest commit with a green run"
    return "deploy.sh refuses it until CI passes"


class GitHubSilent(Exception):
    """GitHub gave no answer this check can use."""


class GitHubNotFound(GitHubSilent):
    """GitHub answered 404."""


def assess(live: str, *, now: datetime, get: Get, config: Config) -> Verdict:
    """Ask GitHub, through *get*, about *live*, the live release's build id.

    Never raises for anything GitHub does.
    """
    try:
        return _assess(get, live, now, config)
    except GitHubSilent as exc:
        return Verdict("silent", f"GitHub did not answer: {exc}", live)
    except (KeyError, TypeError, IndexError, ValueError, AttributeError):
        # GitHub's shape changed, or this module has a bug: the traceback says
        # which (status CR 3).
        record("WARNING", "unexpected answer", traceback=traceback.format_exc())
        return Verdict("silent", "GitHub's answer is not the JSON expected", live)


def _assess(get: Get, live: str, now: datetime, config: Config) -> Verdict:
    if unstamped(live) is not None:
        return first_look(live, {}, config)
    try:
        compare = get(f"compare/{live}...main")
    except GitHubNotFound as exc:
        # A 404 is live off main only if GitHub shows the repo at all: anonymous
        # on a private repo, or a token without access, is a 404 everywhere.
        try:
            get("")
        except GitHubNotFound:
            raise GitHubSilent(
                f"GitHub does not show {config.repo} ({exc}): private, with auth = "
                '"anonymous" or a token that cannot read it?'
            ) from None
        # A base GitHub does not know is live off main, not GitHub silent (status CR 2).
        return Verdict(
            "off_main",
            f"GitHub does not know live {live} ({exc}): main rewritten since the deploy",
            live,
        )
    verdict = first_look(live, compare, config)
    if verdict is not None:
        return verdict
    runs = get(config.runs_path) if config.workflow else None
    found = pushes(compare, runs)
    # One push is main's own, which first_look found to count.
    since, clock = found[0], "measured" if len(found) == 1 else "within_grace"
    if now - since.at > config.grace:
        since, clock = _first_counting(get, live, found, now, config)
    ci = tip_ci(runs, compare["commits"][-1]["sha"])
    return lagging(
        live, compare, since, ci=ci, now=now, grace=config.grace, clock=clock
    )


def _first_counting(
    get: Get, live: str, found: list[Push], now: datetime, config: Config
) -> tuple[Push, Clock]:
    """The oldest push whose diff from *live* counts; ``main``'s (the last) is known to.

    Past :data:`WALK_LIMIT`, the first push not asked about (``walk_limit``):
    every one before it is known not to count, so the code came with it at the
    earliest. A push inside the grace ends the walk too (``within_grace``): it,
    or a newer one, brought the code, and the verdict is ok either way (status
    CR 14).
    """
    for push in found[:-1][:WALK_LIMIT]:
        if now - push.at <= config.grace:
            return push, "within_grace"
        if diff_counts(get(f"compare/{live}...{push.sha}"), config):
            return push, "measured"
    if len(found) - 1 > WALK_LIMIT:
        return found[WALK_LIMIT], "walk_limit"
    return found[-1], "measured"


def github(config: Config, token: str = "", api: str | None = None) -> Get:
    """A ``get`` for :func:`assess`: the repo's REST API, no call started past one deadline.

    ``get("")`` asks for the repo itself. Raises :class:`GitHubSilent` for
    anything but a JSON object: a refusal (with GitHub's message), an error
    page, a timeout, an empty or wrong-shaped 200.
    """
    base = f"{(api or GITHUB_API).rstrip('/')}/repos/{config.repo}"
    deadline = time.monotonic() + CHECK_TIMEOUT_SECONDS
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": f"deploying-releases-drift ({config.repo})",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"

    def get(path: str) -> Mapping:
        left = deadline - time.monotonic()
        if left <= 0:
            limit = f"{CHECK_TIMEOUT_SECONDS:.0f} s"
            raise GitHubSilent(f"Timeout: no GitHub call starts past {limit}")
        timeout = min(REQUEST_TIMEOUT_SECONDS, left)
        request = urllib.request.Request(
            f"{base}/{path}" if path else base, headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                code, raw = int(response.status), response.read()
        except urllib.error.HTTPError as exc:
            error = GitHubNotFound if exc.code == 404 else GitHubSilent
            raise error(f"{exc.code} {_message(exc)}".strip()) from None
        except (OSError, http.client.HTTPException, ValueError) as exc:
            raise GitHubSilent(_failure(exc, timeout)) from None
        try:
            answer = json.loads(raw)
        except ValueError:
            answer = None
        if not isinstance(answer, Mapping):
            raise GitHubSilent(f"{code}, not a JSON object")
        return answer

    return get


def _message(exc: urllib.error.HTTPError) -> str:
    """GitHub's ``message`` from an error answer, or nothing."""
    try:
        message = json.loads(exc.read()).get("message", "")
    except (OSError, ValueError, AttributeError):
        return ""
    return message if isinstance(message, str) else ""


def _failure(exc: BaseException, timeout: float) -> str:
    """No answer, by type and urllib's text; a timeout names the one it ran out of."""
    text = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
    reason = getattr(exc, "reason", exc)
    if isinstance(exc, TimeoutError) or isinstance(reason, TimeoutError):
        text += f" (timeout {timeout:.3g} s)"
    return text


def deliberate_alert(live: str) -> Verdict:
    """The deliberate alert ``--test-alert`` sends: proves the channels."""
    return Verdict(
        "test",
        f"a test alert from the drift check, sent by hand; live {live}",
        UNKNOWN if unstamped(live) else live,
    )


def _main(compare: Mapping) -> str:
    return compare["commits"][-1]["sha"][:12]


def _ahead(live: str, compare: Mapping) -> str:
    n = compare["total_commits"]
    return (
        f"live {live}, main {_main(compare)}: {n} commit{'' if n == 1 else 's'} ahead"
    )


def _parse(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00"))


def _stamp(at: datetime) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


# --- the release, the credentials and the check-in ---------------------------


def read_revision(path: Path) -> str:
    """The ``REVISION`` file's stripped contents; ``dev`` when it is absent.

    A file that is there but unreadable or empty is a broken release, so it
    reads as ``unknown``, never ``dev``, which would pass it off as a checkout.
    """
    try:
        return path.read_text().strip() or UNKNOWN
    except FileNotFoundError:
        return DEV
    except (OSError, ValueError):
        return UNKNOWN


def read_credential(name: str) -> str:
    """The unit's ``LoadCredential=`` *name*, stripped; ``""`` when there is none.

    Absent, empty and a lone-newline ``SetCredential=`` fallback all read as
    ``""``; outside a unit there is no ``$CREDENTIALS_DIRECTORY`` at all.
    """
    directory = os.environ.get("CREDENTIALS_DIRECTORY")
    if not directory:
        return ""
    try:
        return (Path(directory) / name).read_text().strip()
    except (FileNotFoundError, NotADirectoryError):
        return ""


class CheckinFailed(Exception):
    """co-status did not take the check-in: its answer, or why there was none."""


def post_checkin(
    config: Config,
    key: str,
    verdict: Verdict,
    *,
    timeout: float = CHECKIN_TIMEOUT_SECONDS,
) -> int:
    """Check in once; return co-status's answer code (202), or raise :class:`CheckinFailed`.

    co-status's contract (CannObserv/status#51): ``POST <base>/<id>/checkin``
    with ``status``, ``variables`` and, on an alert, ``metadata``, and an
    ``X-API-Key``, answered 202. A failed template preview is a 422 with nothing
    recorded. One attempt, never a loop: the next run is the retry.
    """
    if not _SECRET.fullmatch(key):
        raise CheckinFailed(
            f"the {CHECKIN_KEY} credential is not one token of printable ASCII; reinstall it"
        )
    body: dict[str, object] = {
        "status": verdict.status,
        "variables": verdict.variables(),
    }
    metadata = verdict.metadata()
    if metadata is not None:
        body["metadata"] = metadata
    request = urllib.request.Request(
        f"{config.checkin_url}/{config.monitor}/checkin",
        data=json.dumps(body).encode(),
        headers={"X-API-Key": key, "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            code, raw = int(response.status), response.read()
    except urllib.error.HTTPError as exc:
        code, raw = int(exc.code), exc.read()
    except (OSError, http.client.HTTPException, ValueError) as exc:
        # By type and urllib's own text, which names the reason, never a header.
        raise CheckinFailed(f"{type(exc).__name__}: {exc}") from None
    if code != 202:
        raise CheckinFailed(f"{code} {_detail(raw)}".strip())
    return code


def _detail(raw: bytes) -> str:
    try:
        detail = json.loads(raw).get("detail", "")
    except (ValueError, AttributeError):
        return ""
    return detail if isinstance(detail, str) else str(detail)


def record(level: str, message: str, **fields: object) -> None:
    """One JSON line on stdout, which the journal keeps under the unit's name."""
    line = {"level": level, "message": message, "logger": "deploy_drift", **fields}
    print(json.dumps(line, default=str), flush=True)


# --- the host: its units and host configs against the live release (#741) ----
#
# A copy of the core's rules (deploy.sh, core version 1), held equal to its bash
# by gregoryfoster/skills' differential test: a rule changed in one copy and not
# the other fails there, before either ships.


def is_unit_name(name: str, project: str) -> bool:
    """The core's ``is_unit_name``: one of *project*'s units."""
    patterns = (".service", ".timer", "-*.service", "-*.timer", "@*.service")
    return any(fnmatch.fnmatchcase(name, project + p) for p in patterns)


def units_of(units: Path, project: str) -> list[str]:
    """The core's ``units_of``: the release's units, by name."""
    try:
        paths = sorted(units.iterdir())
    except OSError:
        return []
    return [p.name for p in paths if is_unit_name(p.name, project) and _file(p)]


def _text(path: Path) -> str:
    """A file's text, or ``""`` when it can't be read."""
    try:
        return path.read_bytes().decode("utf-8", "replace")
    except OSError:
        return ""


def _file(path: Path) -> bool:
    """``-f``: never raises, where ``Path.is_file`` does on EACCES before 3.14."""
    return os.path.isfile(path)


def workdir_of(unit: Path) -> str:
    """The core's ``workdir_of``: a unit's last WorkingDirectory=, without its "-"."""
    try:
        text = unit.read_bytes().decode("utf-8", "surrogateescape")
    except OSError:
        return ""
    found = re.findall(r"^WorkingDirectory= *(.*)$", text, flags=re.M)
    return found[-1].removeprefix("-") if found else ""


def target_of(units: Path, name: str, root: str) -> str:
    """The core's ``target_of``: ``live``, ``dev``, or ``none``; a timer's is its service's."""
    if name.endswith(".timer"):
        name = name.removesuffix(".timer") + ".service"
    return {f"{root}/live": "live", f"{root}/dev": "dev"}.get(
        workdir_of(units / name), "none"
    )


def home_target(units: Path, project: str, root: str) -> str | None:
    """Where a unit under no target goes: ``live`` when a unit runs it, else ``dev``.

    ``None`` when no unit runs either, which the core refuses to deploy.
    """
    found = {target_of(units, n, root) for n in units_of(units, project)}
    return next((t for t in ("live", "dev") if t in found), None)


def live_units(units: Path, project: str, root: str) -> list[str] | None:
    """The core's ``units_for live``: the release's units that go with live."""
    home = home_target(units, project, root)
    if home is None:
        return None
    wanted = ("live", "none") if home == "live" else ("live",)
    return [n for n in units_of(units, project) if target_of(units, n, root) in wanted]


def project_of(units: Path) -> str | None:
    """The units' prefix: the one ``<project>-drift.service`` under *units* that
    runs this module (another ``*-drift.service``, as vendoring-openapi-client's
    live drift, is not it)."""
    try:
        paths = sorted(units.glob("*-drift.service"))
    except OSError:
        return None
    found = [
        p.name.removesuffix("-drift.service")
        for p in paths
        if _file(p) and _RUNS_THIS.search(_text(p))
    ]
    found = [p for p in found if re.fullmatch(r"[a-z][a-z0-9-]*", p)]
    return found[0] if len(found) == 1 else None


_RUNS_THIS = re.compile(r"^ExecStart=.*\bscripts/deploy_drift\.py\b", flags=re.M)


def compare_file(ours: Path, theirs: Path) -> tuple[str, str]:
    """``same``, ``missing``, ``differs`` or ``unreadable``, and why, for *theirs*.

    As the core's ``-e`` and ``cmp -s``: a dangling link is missing, a
    directory differs. Unreadable is the drift unit's own sandbox: a 0600 file.
    *ours*, the release's, is read first and outside: a release that can't be
    read is no finding about the host.
    """
    want = ours.read_bytes()
    try:
        return ("same" if theirs.read_bytes() == want else "differs"), ""
    except (FileNotFoundError, NotADirectoryError):
        return "missing", ""
    except IsADirectoryError:
        return "differs", ""
    except OSError as exc:
        if exc.errno == errno.ELOOP:  # the core's -e is false for it too
            return "missing", ""
        return "unreadable", exc.strerror or type(exc).__name__


def drop_in_dirs(name: str) -> list[str]:
    """The directory names (a glob for a template's instances) systemd reads
    drop-ins for unit *name* from: its own, and each dash prefix's
    (``acme-.service.d`` for ``acme-api.service``)."""
    unit, _, kind = name.rpartition(".")
    stem, at, instance = unit.partition("@")
    found = [f"{stem[: i + 1]}.{kind}.d" for i, c in enumerate(stem) if c == "-" and i]
    if at and not instance:
        found.append(f"{stem}@*.{kind}.d")  # the template's and every instance's
    elif at:
        found += [f"{stem}@.{kind}.d", f"{name}.d"]
    else:
        found.append(f"{name}.d")
    return found


def drop_ins(name: str) -> list[tuple[Path, str]]:
    """The drop-ins systemd reads for unit *name* from :data:`DROP_IN_DIRS`.

    Each is ``(path, "")``, or ``(directory, why)`` for a directory that can't
    be listed. As systemd, only ``*.conf``, and never a hidden one.
    """
    found: list[tuple[Path, str]] = []
    for directory in DROP_IN_DIRS:
        base = HOST / directory
        for pattern in drop_in_dirs(name):
            dirs = sorted(base.glob(pattern)) if "*" in pattern else [base / pattern]
            for d in dirs:
                try:
                    names = sorted(e.name for e in os.scandir(d))
                except (FileNotFoundError, NotADirectoryError):
                    continue
                except OSError as exc:
                    found.append((d, exc.strerror or type(exc).__name__))
                    continue
                found += [
                    (d / n, "") for n in names if n.endswith(".conf") and n[0] != "."
                ]
    return found


def leftovers(units: Path, project: str) -> list[str]:
    """The core's ``note_units_not_in_release``: installed, and in no live release."""
    try:
        paths = sorted((HOST / UNIT_DIR).iterdir())
    except OSError:
        return []
    return [
        p.name
        for p in paths
        if is_unit_name(p.name, project) and _file(p) and not _file(units / p.name)
    ]


@dataclass(frozen=True)
class HostReport:
    """The host against the live release: faults by kind, and notes, never faults."""

    findings: tuple[tuple[HostKind, str], ...] = ()
    notes: tuple[str, ...] = ()


def _host_path(path: Path) -> str:
    return "/" + path.relative_to(HOST).as_posix()


def host_drift(release: Path, config: Config, live: str) -> HostReport:
    """Every way the host's units and host configs differ from *release*'s, and
    whether the core has proved live.

    Reads files only: no GitHub, no bus. Never raises for anything on the host.
    """
    units = release / config.units_dir
    where = f"the live release's {config.units_dir}/"
    project = project_of(units)
    if project is None:
        why = (
            f"not exactly one <project>-drift.service in {where} runs this check: "
            "is units_dir right?"
        )
        return HostReport((("unit", why),))
    root = f"/srv/{project}"
    try:
        lock = deploy_lock(HOST / root.lstrip("/"))
    except BlockingIOError:
        return HostReport(notes=(f"a deploy holds {root}: the host is read next run",))
    try:
        return _host_drift(units, where, project, root, config, live)
    finally:
        if lock is not None:
            os.close(lock)


def deploy_lock(root: Path) -> int | None:
    """A shared hold on the core's deploy lock, ``flock`` on *root* itself.

    Raises :class:`BlockingIOError` while a deploy holds it: mid-deploy, the
    link and the units disagree for seconds. ``None`` with no *root* to lock,
    or no lock to take.
    Held only while the host is read, milliseconds: a deploy starting then
    is refused as "another deploy is running", and the next try runs.
    """
    try:
        fd = os.open(root, os.O_RDONLY)
    except OSError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise
    except OSError:  # no locking here at all: read unguarded, as v1's never were
        os.close(fd)
        return None
    return fd


def link_name(path: Path) -> str | None:
    """The last part of what the link *path* names, or ``None`` when it is no link.

    Read, never followed: the target may be ``none``, or a pruned release. The
    check itself runs from under ``/srv/<project>``, so it can search it.
    """
    try:
        return os.path.basename(os.readlink(path))
    except OSError:
        return None


def unproved(root: str, live: str) -> str | None:
    """What to say of the core's mark on a live it has not proved, or ``None``.

    The build is the ``live`` link's, not this check's own release: a deploy may
    have ended since the check started, and ``--verify`` with the old build would
    switch back to it. *live*, the check's own, is the fallback.
    """
    here = HOST / root.lstrip("/")
    proved = link_name(here / "live.unproved")
    if proved is None:
        return None
    build = link_name(here / "live") or ""
    if not _BUILD.fullmatch(build):
        build = live if unstamped(live) is None else "<sha12>"
    return (
        f"no deploy has proved live on {build} (the last build proved there: "
        f"{proved}), so its services may be down or on an older build: "
        f"scripts/deploy.sh --target live --verify {build} restarts and proves them"
    )


def _host_drift(
    units: Path, where: str, project: str, root: str, config: Config, live: str
) -> HostReport:
    findings: list[tuple[HostKind, str]] = []
    mark = unproved(root, live)
    if mark is not None:
        findings.append(("unproved", mark))
    names = live_units(units, project, root)
    if not names:
        why = f"no unit in {where} runs {root}/live: is units_dir right?"
        return HostReport((*findings, ("unit", why)))
    deploy = f"scripts/deploy.sh {live if unstamped(live) is None else '<sha12>'}"
    owned = {dest for _, dest in config.host_configs}
    #: Each drop-in once, with every live unit it reaches: a dash prefix's
    #: (acme-.service.d/) reaches them all. Its "why" when it can't be listed.
    reach: dict[str, tuple[str, list[str]]] = {}
    for name in names:
        state, why = compare_file(units / name, HOST / UNIT_DIR / name)
        if state == "missing":
            findings.append(("unit", f"{name} is not installed: {deploy} installs it"))
        elif state == "differs":
            findings.append(
                (
                    "unit",
                    f"installed {name} differs from {where}{name}: put the change "
                    f"in the release, or {deploy} puts the release's back",
                )
            )
        elif state == "unreadable":
            findings.append(("unit", f"cannot read installed {name} ({why})"))
        for path, why in drop_ins(name):
            if why or _host_path(path) not in owned:
                reach.setdefault(_host_path(path), (why, []))[1].append(name)
    for path, (why, reached) in reach.items():
        units_named = ", ".join(reached)
        if why:
            said = f"cannot list {path} ({why}): the drop-ins of {units_named}"
        else:
            said = (
                f"{units_named} {'carry' if len(reached) > 1 else 'carries'} {path}, "
                "which the release doesn't: remove it and systemctl daemon-reload, "
                "or put it in the release"
            )
        findings.append(("unit", said))
    for rel, dest in config.host_configs:
        if not _file(units / rel):
            continue
        state, why = compare_file(units / rel, HOST / dest.lstrip("/"))
        said = {
            "missing": f"host config {config.units_dir}/{rel} is not installed at "
            f"{dest}; install it by hand (DEPLOYMENT.md)",
            "differs": f"host config {config.units_dir}/{rel} differs from {dest}; "
            "install it by hand (DEPLOYMENT.md)",
            "unreadable": f"can't read {dest} ({why}): drop it from host_configs, "
            "or make it world-readable",
        }.get(state)
        if said:
            findings.append(("host_config", said))
    notes = tuple(
        f"{name} is installed but not in {where}; it keeps running"
        for name in leftovers(units, project)
    )
    return HostReport(tuple(findings), notes)


def combine(github: Verdict, host: HostReport) -> Verdict:
    """GitHub's verdict and the host's as one check-in: the highest kind its fault.

    The fault's own findings lead the body, then GitHub's, then the rest. A
    host finding is sent when GitHub is silent too, and says so.
    """
    kinds = {github.kind, *(k for k, _ in host.findings)}
    kind = next((k for k in PRECEDENCE if k in kinds), github.kind)
    lead = [text for k, text in host.findings if k == kind]
    rest = [text for k, text in host.findings if k != kind]
    body = "; ".join([*lead, github.body, *rest, *host.notes])
    texts = tuple(text for _, text in host.findings)
    return Verdict(kind, body, github.live, github.main, texts, github.clock)


# --- the command: one check, one check-in, one record ------------------------


def main(argv: list[str] | None = None) -> int:
    """One drift check, one check-in, one ``drift check`` record. Never a retry."""
    parser = argparse.ArgumentParser(
        description="the drift check: does live lag origin/main in code that runs?"
    )
    parser.add_argument(
        "--test-alert",
        action="store_true",
        help="send one test alert, asking GitHub nothing",
    )
    args = parser.parse_args(argv)

    live = read_revision(RELEASE / "REVISION")
    try:
        config = load_config(RELEASE / "pyproject.toml")
    except ConfigError as exc:
        record("ERROR", "drift check refused", revision=live, errors=str(exc))
        return 2
    token = read_credential(GITHUB_TOKEN) if config.auth == "token" else ""
    asks_github = not args.test_alert
    if asks_github and config.auth == "token" and not _SECRET.fullmatch(token):
        # Never anonymous instead: a private repo is a 404 to it, an alert an hour.
        why = (
            f'auth = "token" and no usable {GITHUB_TOKEN} credential (LoadCredential=)'
        )
        record("ERROR", "drift check refused", revision=live, errors=why)
        return 2

    if args.test_alert:
        verdict = deliberate_alert(live)
    else:
        get = github(config, token)
        verdict = assess(live, now=datetime.now(UTC), get=get, config=config)
        try:
            verdict = combine(verdict, host_drift(RELEASE, config, live))
        except Exception:  # a bug here: never a false ok, never a lost alert
            record("WARNING", "unexpected host check", traceback=traceback.format_exc())
            failed = "the host check failed (its traceback is in the journal)"
            # GitHub's verdict as it settled it, its body followed by the
            # failure: an unstamped release stays ``unknown`` (version 4, #795).
            verdict = replace(verdict, body=f"{verdict.body}; {failed}")
            if verdict.status != "alert":
                verdict = replace(verdict, kind="silent")
    fields = {
        "revision": live,
        "main": verdict.main,
        "kind": verdict.kind,
        "body": verdict.body,
        "clock": verdict.clock,
        "host": list(verdict.host),
    }
    if verdict.status is None:
        record("WARNING", "drift check", **fields, checkin=None)
        return 1
    key = read_credential(CHECKIN_KEY)
    missing = [
        name
        for name, value in (
            ("monitor", config.monitor),
            (f"the {CHECKIN_KEY} credential", key),
        )
        if not value
    ]
    if missing:
        record(
            "ERROR",
            "drift check",
            **fields,
            checkin=f"not sent: missing {', '.join(missing)}",
        )
        return 1
    try:
        code = post_checkin(config, key, verdict)
    except CheckinFailed as exc:
        record("ERROR", "drift check", **fields, checkin=f"failed: {exc}")
        return 1
    level = "INFO" if verdict.status == "ok" else "WARNING"
    record(level, "drift check", **fields, checkin=code)
    return 0


if __name__ == "__main__":
    sys.exit(main())
