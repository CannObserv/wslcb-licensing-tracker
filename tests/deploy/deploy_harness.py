# tests/deploy/deploy_harness.py — the deploy core's hook harness (deploying-releases).
# deploying-releases-harness: version 3
# deploying-releases-harness-sha256: 7d255e362beb37596059dd665c4468e83e8a093ab826cd3a333d897a644f32dd
"""Run this repo's own deploy hooks through its installed core, on a throwaway world.

Installed by deploying-releases' ``install.sh --harness`` (gregoryfoster/skills#640)
and never edited here: an upgrade is a reviewable diff, and ``install.sh
--harness --check`` says when this copy is not the skill's. The tests that use
it are the repo's own, in ``tests/deploy/test_deploy_hooks.py``.

It is the stub layer of the skill's own rig for the core, made generic. A
:class:`Harness` reads ``PROJECT``, ``SERVICE_DIR``, ``UNITS_DIR``, ``CI``,
``CI_JOBS`` and ``UV_WRAPPER`` by sourcing ``scripts/deploy_hooks.sh``, then:

- commits this repo's working tree (tracked and untracked, not ignored, no
  submodule) to a temporary origin, and clones it: the checkout runs the
  installed ``scripts/deploy.sh`` with this repo's hooks;
- rewrites ``/srv/<PROJECT>`` in each file under ``UNITS_DIR`` to its own
  root, so a unit's ``WorkingDirectory=`` is a target there;
- installs every unit as the release has it, enables each with an
  ``[Install]`` section, and starts each enabled long-running service;
- puts stubs on ``PATH`` for ``uv``, ``sudo``, ``systemctl``, ``journalctl``,
  ``stat``, ``curl``, ``gh``, ``getent``, ``logger`` and the release venv's
  ``python``, which record every call. ``UV_WRAPPER`` is a pass-through.

One fake per verify helper, registered before :meth:`Harness.deploy`:

- ``verify_http_health``: :meth:`Harness.health` maps a URL to the unit whose
  release it reports, under a field (``revision`` by default) or in a ``body``
  the test gives, while that unit is active; a unit that died refuses the
  connection, as curl finds it. :meth:`Harness.health_on` answers otherwise, or
  not at all, for one build (version 3, #852);
- ``verify_next_tick``: every installed service ticks on its own, every
  ``FAKE_TICK_EVERY`` polls (2); :meth:`Harness.journal` gives it the JSON line
  it logs, with the build it serves as ``revision``;
- ``verify_forced_run``: :meth:`Harness.forced_run` names the state file a
  forced ``systemctl start`` writes, ``{"outcome": "done", "revision": ...}``.

``FAKE_*`` keywords to :meth:`Harness.deploy` play a failure for one run. A
build is a sha12, as :meth:`Harness.build` gives it; a unit list is space
separated; a pattern is a shell glob:

- ``FAKE_SYNC_FAIL``, ``FAKE_COMPILE_FAIL``, ``FAKE_BROKEN_VENV``: the build;
- ``FAKE_CI_ERROR`` (GitHub refuses, with that message);
- ``FAKE_DIES_ON`` (a build every restarted service dies on),
  ``FAKE_RESTART_FAIL`` (units whose restart fails);
- ``FAKE_START_FAIL`` (patterns whose ``systemctl start`` fails: a
  ``<p>-migrate@*`` oneshot), ``FAKE_RUN_FAIL_ON`` (a build a forced run fails
  on), ``FAKE_TICK_FAIL_ON`` (a build a tick fails on);
- ``FAKE_HEALTH_DOWN``, ``FAKE_HEALTH_STALE_ON`` (a build health misreports);
- ``FAKE_INACTIVE`` (units ``is-active`` denies: a stopped timer).

A deploy is handed a stand-in ``DEPLOY_GITHUB_TOKEN``, for ``CI_AUTH=token``, and
never the caller's own GitHub tokens. ``DEPLOY_GITHUB_TOKEN=""`` plays a shell
with none.

Anything else a hook runs is the host's own command; :meth:`Harness.stub`
replaces it (``npm``, or ``fake-python``, the release venv's interpreter).

Linux only, as the core is: it needs GNU coreutils and util-linux ``flock``.
Elsewhere a harness skips, loudly; ``GNUBIN_REQUIRED=1`` makes that a failure.
Stdlib and pytest only.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

# The core's own unit names, as its is_unit_name() matches them.
UNIT_NAME = r"^{p}(\.(service|timer)|-[^/]*\.(service|timer)|@[^/]*\.service)$"
# In a Harness.health() body, a value that is the build the unit serves.
BUILD = "<build>"
# A uv.lock for a tree that has none: the core only greps it.
UV_LOCK = 'version = 1\n\n[[package]]\nname = "app"\nversion = "0.1.0"\n'

STUB_WRAPPER = r"""#!/usr/bin/env bash
echo "uv-wrapper $*" >> "$FAKE_LOG"
exec "$@"
"""

STUB_UV = r"""#!/usr/bin/env bash
echo "uv $PWD $*" >> "$FAKE_LOG"
case "$1" in
  sync)
    [[ -n "${FAKE_SYNC_FAIL:-}" ]] && exit 1
    mkdir -p .venv/bin
    printf 'home = %s\n' /usr/bin > .venv/pyvenv.cfg
    cp "$FAKE_STUBS/fake-python" .venv/bin/python ;;
esac
exit 0
"""

# The release venv's interpreter: `-c` is the core's probe, which prints REVISION or dev.
STUB_PYTHON = r"""#!/usr/bin/env bash
echo "python $PWD $*" >> "$FAKE_LOG"
while [[ "$1" == -I || "$1" == -B ]]; do shift; done
case "$1" in
  -m) [[ "$2" == compileall && -n "${FAKE_COMPILE_FAIL:-}" ]] && exit 1 ;;
  -c)
    [[ -n "${FAKE_BROKEN_VENV:-}" ]] && { echo "probe: no interpreter" >&2; exit 2; }
    cat REVISION 2>/dev/null || echo dev ;;
esac
exit 0
"""

# Root, as a ledger (FAKE_ROOT_OWNED) of what root owns, kept unwritable except
# through here. `sudo -n -u <user> <cmd>` runs <cmd> as the caller.
STUB_SUDO = r"""#!/usr/bin/env bash
if [[ "$1" == -n ]]; then shift; else echo "sudo-without-n $*" >> "$FAKE_LOG"; fi
echo "sudo $*" >> "$FAKE_LOG"
if [[ "$1" == -u ]]; then shift 2; exec "$@"; fi
as_root() {
  local kind path opened=() rc=0
  while read -r kind path; do
    [[ -d "$path" && ! -L "$path" ]] && /bin/chmod u+w "$path" && opened+=("$path")
  done <"$FAKE_ROOT_OWNED"
  if [[ "$1" == rm && "$2" == -rf ]]; then
    for path in "${@:3}"; do [[ -e "$path" ]] && /bin/chmod -R u+w "$path"; done
  fi
  "$@" || rc=$?
  for path in "${opened[@]}"; do [[ -d "$path" ]] && /bin/chmod a-w "$path"; done
  return $rc
}
ledger() { echo "$1 $2" >>"$FAKE_ROOT_OWNED"; }
case "$1" in
  install)
    args=()
    while (($#)); do
      if [[ ("$1" == -o || "$1" == -g) && "$2" == root ]]; then shift 2; continue; fi
      args+=("$1"); shift
    done
    set -- "${args[@]}"
    as_root "$@" || exit
    if [[ "$2" == -d* && " $* " != *" -o "* ]]; then
      ledger D "${@: -1}"
      /bin/chmod a-w "${@: -1}"
    fi
    exit 0 ;;
  chown)
    [[ "$2" == -R && "$3" == root:root ]] || { echo "stub sudo: chown $*?" >&2; exit 1; }
    ledger R "$4"
    exit 0 ;;
  rm)
    as_root "$@" || exit
    for path in "${@:2}"; do
      [[ -e "$path" || -L "$path" ]] || sed -i "\#^[DR] $path\(/.*\)\{0,1\}\$#d" "$FAKE_ROOT_OWNED"
    done
    exit 0 ;;
  ln | mv | chmod | touch | tee) as_root "$@"; exit ;;
  readlink) exec readlink "${@:2}" ;;
  systemctl) shift; FAKE_VIA_SUDO=1 exec systemctl "$@" ;;
esac
echo "stub sudo: $*?" >&2
exit 1
"""

STUB_STAT = r"""#!/usr/bin/env bash
if [[ "$1" == -c && ( "$2" == %u || "$2" == %u:%g ) ]]; then
  path="${@: -1}"
  while read -r kind owned; do
    if [[ "$path" == "$owned" || ("$kind" == R && "$path" == "$owned"/*) ]]; then
      [[ "$2" == %u ]] && echo 0 || echo 0:0
      exit 0
    fi
  done <"$FAKE_ROOT_OWNED"
fi
exec @STAT@ "$@"
"""

# systemd, as far as the core and a hook ask it, for any of the repo's units.
# Each reports the build its installed WorkingDirectory= serves.
STUB_SYSTEMCTL = r"""#!/usr/bin/env bash
[[ -n "${FAKE_VIA_SUDO:-}" ]] || echo "systemctl $*" >> "$FAKE_LOG"
state="$FAKE_STATE"
raw_wd() { sed -n 's/^WorkingDirectory=//p' "$FAKE_UNIT_DIR/$1" 2>/dev/null | tail -n 1; }
wd_of() { local wd; wd="$(raw_wd "$1")"; echo "${wd#-}"; }
served() {
  local rev
  rev="$(cd -P "$(wd_of "$1")" 2>/dev/null && cat REVISION 2>/dev/null)" || rev=""
  echo "${rev:-dev}"
}
listed() { [[ " $2 " == *" $1 "* ]]; }
matches() { # <unit> <patterns>
  local pattern patterns
  read -ra patterns <<<"$2"
  for pattern in "${patterns[@]}"; do
    # The right side unquoted on purpose: a FAKE_START_FAIL entry is a glob.
    # shellcheck disable=SC2053
    [[ "$1" == $pattern ]] && return 0
  done
  return 1
}
oneshot() { grep -qx 'Type=oneshot' "$FAKE_UNIT_DIR/$1" 2>/dev/null; }
case "$1" in
  show)
    shift; props=(); value=0; unit=""
    while (($#)); do
      case "$1" in -p) props+=("$2"); shift ;; --value) value=1 ;; *) unit="$1" ;; esac
      shift
    done
    rc=0 tick=""
    if [[ " ${props[*]} " == *" InvocationID "* ]]; then
      n=$(( $(cat "$state/$unit.polls" 2>/dev/null || echo 0) + 1 ))
      echo "$n" > "$state/$unit.polls"
      build="$(served "$unit")"
      tick="${unit%.service}-tick-$(( n / ${FAKE_TICK_EVERY:-2} ))"
      [[ "$build" == "${FAKE_TICK_FAIL_ON:-none}" ]] && rc=1
      echo "$tick $build" > "$state/$unit.tick"
    fi
    for p in "${props[@]}"; do
      case "$p" in
        MainPID) v="$(cat "$state/$unit.pid" 2>/dev/null || echo 0)" ;;
        ActiveState)
          if oneshot "$unit"; then v=inactive
          else v="$(cat "$state/$unit.active" 2>/dev/null || echo inactive)"; fi ;;
        NeedDaemonReload) v=no ;;
        # As systemd reports it: WorkingDirectory=-<path> is !<path>.
        WorkingDirectory) v="$(raw_wd "$unit")"; [[ "$v" == -* ]] && v="!${v#-}" ;;
        InvocationID) v="$tick" ;;
        Result) v=success; ((rc == 0)) || v=exit-code ;;
        ExecMainStatus) v="$rc" ;;
        *) v="" ;;
      esac
      if ((value)); then echo "$v"; else echo "$p=$v"; fi
    done ;;
  restart)
    unit="$2"
    listed "$unit" "${FAKE_RESTART_FAIL:-}" && exit 1
    # systemd's 200/CHDIR: a WorkingDirectory= that does not resolve never starts.
    cwd="$(cd -P "$(wd_of "$unit")" 2>/dev/null && pwd)" || { echo failed > "$state/$unit.active"; exit 1; }
    n=$(( $(cat "$state/next-pid") + 1 )); echo "$n" > "$state/next-pid"
    echo "$n" > "$state/$unit.pid"
    if [[ "$(served "$unit")" == "${FAKE_DIES_ON:-none}" ]]; then
      echo failed > "$state/$unit.active"
    else
      echo active > "$state/$unit.active"
    fi
    mkdir -p "$FAKE_PROC/$n"
    ln -sfn "$cwd" "$FAKE_PROC/$n/cwd" ;;
  start)
    unit="${@: -1}"
    matches "$unit" "${FAKE_START_FAIL:-}" && exit 1
    while IFS=$'\t' read -r name file; do
      [[ "$name" == "$unit" ]] || continue
      build="$(served "$unit")"
      [[ "$build" == "${FAKE_RUN_FAIL_ON:-none}" ]] && exit 1
      jq -nc --arg b "$build" '{outcome: "done", revision: $b}' > "$file"
    done < "$FAKE_DIR/runs.tsv"
    exit 0 ;;
  try-restart) listed "$2" "${FAKE_RESTART_FAIL:-}" && exit 1 ;;
  is-active)
    unit="${@: -1}"
    listed "$unit" "${FAKE_INACTIVE:-}" && exit 3
    if [[ "$unit" == *.timer ]]; then [[ -f "$FAKE_UNIT_DIR/$unit" ]] || exit 3
    else [[ "$(cat "$state/$unit.active" 2>/dev/null)" == active ]] || exit 3; fi ;;
  is-enabled)
    unit="${@: -1}"
    grep -qxF "$unit" "$state/enabled" 2>/dev/null || exit 1 ;;
  enable)
    echo "${@: -1}" >> "$state/enabled" ;;
esac
exit 0
"""

# A tick's journal: the line Harness.journal() gave its unit, on the build it served.
STUB_JOURNALCTL = r"""#!/usr/bin/env bash
echo "journalctl $*" >> "$FAKE_LOG"
id=""
for arg in "$@"; do [[ "$arg" == _SYSTEMD_INVOCATION_ID=* ]] && id="${arg#*=}"; done
[[ -n "$id" ]] || exit 0
for file in "$FAKE_STATE"/*.tick; do
  [[ -f "$file" ]] || continue
  read -r tick build < "$file"
  [[ "$tick" == "$id" ]] || continue
  unit="$(basename "$file" .tick)"
  while IFS=$'\t' read -r name message; do
    [[ "$name" == "$unit" ]] || continue
    jq -nc --arg m "$message" --arg b "$build" '{level: "INFO", message: $m, revision: $b}'
  done < "$FAKE_DIR/journal.tsv"
done
exit 0
"""

# Health endpoints from Harness.health(), answering while their unit runs; GitHub's Actions API from <tmp>/ci
# (runs-<n>.json in turn, the last repeating; jobs-<id>.json), else one green
# push run whose jobs are CI_JOBS; anything else refuses to connect.
STUB_CURL = r"""#!/usr/bin/env bash
url="${@: -1}"
echo "curl $url" >> "$FAKE_LOG"
ci="$FAKE_DIR/ci"
while IFS=$'\t' read -r endpoint unit field body; do
  [[ "$endpoint" == "$url" ]] || continue
  [[ -z "${FAKE_HEALTH_DOWN:-}" ]] || exit 7
  # A unit that is not running answers nothing: curl's connection refused.
  [[ "$(cat "$FAKE_STATE/$unit.active" 2>/dev/null)" == active ]] || exit 7
  wd="$(sed -n 's/^WorkingDirectory=-\{0,1\}//p' "$FAKE_UNIT_DIR/$unit" | tail -n 1)"
  rev="$(cd -P "$wd" 2>/dev/null && cat REVISION 2>/dev/null)" || rev=""
  rev="${rev:-dev}"
  # Harness.health_on(): the last answer for this build and URL, null for none.
  while IFS=$'\t' read -r build on answer; do
    [[ "$build" == "$rev" && "$on" == "$url" ]] && body="$answer"
  done < "$FAKE_DIR/health-on.tsv"
  [[ "$body" != null ]] || exit 7
  [[ "$rev" == "${FAKE_HEALTH_STALE_ON:-none}" ]] && rev=stale
  if [[ -n "$body" ]]; then
    jq -c --arg r "$rev" 'walk(if . == "<build>" then $r else . end)' <<<"$body"
  else
    jq -nc --arg f "$field" --arg r "$rev" '{status: "ok"} + {($f): $r}'
  fi
  exit 0
done < "$FAKE_DIR/health.tsv"
if [[ "$url" != https://api.github.com/* ]]; then
  echo "curl: (7) Failed to connect to $url (no Harness.health() for it)" >&2
  exit 7
fi
if [[ -n "${FAKE_CI_ERROR:-}" ]]; then
  [[ " $* " == *" --fail-with-body "* ]] && jq -nc --arg m "$FAKE_CI_ERROR" '{message: $m}'
  exit 22
fi
case "$url" in
  */jobs*)
    id="${url#*/actions/runs/}"; id="${id%%/*}"
    cat "$ci/jobs-$id.json" 2>/dev/null || cat "$ci/default-jobs.json" ;;
  *)
    sha="${url#*head_sha=}"; sha="${sha%%&*}"
    n="$(cat "$ci/polls")"; echo $((n + 1)) > "$ci/polls"
    answers=("$ci"/runs-*.json)
    if [[ -e "${answers[0]}" ]]; then
      last=$((${#answers[@]} - 1))
      cat "$ci/runs-$((n < last ? n : last)).json"
    else
      jq -nc --arg sha "$sha" '{workflow_runs: [{id: 1, head_sha: $sha, event: "push",
        head_branch: "main", status: "completed", conclusion: "success",
        created_at: "2026-10-01T00:00:00Z", html_url: "https://github.test/runs/1"}]}'
    fi ;;
esac
"""

STUB_GH = r"""#!/usr/bin/env bash
echo "gh token=${GH_TOKEN:+leaked}${GITHUB_TOKEN:+leaked} $*" >> "$FAKE_LOG"
exec curl -sS --fail-with-body "https://api.github.com/${@: -1}"
"""

STUB_LOGGER = r"""#!/usr/bin/env bash
echo "logger $*" >> "$FAKE_LOG"
"""

STUB_GETENT = r"""#!/usr/bin/env bash
echo "getent $*" >> "$FAKE_LOG"
[[ "$1" == passwd && " ${FAKE_USERS:-} " == *" $2 "* ]] || exit 2
"""


def clean_env(extra: dict | None = None) -> dict:
    """The caller's environment without GIT_*: a commit hook's GIT_DIR or
    GIT_INDEX_FILE would point the throwaway repo's git at this one."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(extra or {})
    return env


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env=clean_env(),
    )
    return result.stdout.strip()


def _cannot_run(reason: str) -> None:
    """Skip, loudly; or fail under GNUBIN_REQUIRED=1, where the harness must run."""
    required = "GNUBIN_REQUIRED=1 makes this a failure"
    message = f"{reason}: the deploy hook tests DID NOT RUN ({required})"
    if os.environ.get("GNUBIN_REQUIRED", "") not in ("", "0"):
        pytest.fail(message)
    pytest.skip(message)


def require_linux_tools() -> None:
    """The core runs on a Linux host: GNU stat and mv, util-linux flock, jq, bash 4."""
    missing = [t for t in ("flock", "jq", "git", "bash") if shutil.which(t) is None]
    if missing:
        _cannot_run(f"needs {', '.join(missing)} on PATH (a Linux host's tools)")
    probe = subprocess.run(["stat", "-c", "%a", "/"], capture_output=True, text=True)
    if probe.returncode != 0:
        _cannot_run("stat is not GNU stat (no -c), so this is not a Linux host")
    bash = subprocess.run(
        ["bash", "-c", "echo ${BASH_VERSINFO[0]}"], capture_output=True, text=True
    )
    if int(bash.stdout.strip() or 0) < 4:
        _cannot_run("bash on PATH is older than 4")


def hooks_config(repo: Path) -> dict:
    """What the core reads from the repo's hooks, by sourcing them as it does."""
    script = (
        'source "$1"; printf "%s\\n" "$PROJECT" "${SERVICE_DIR:-.}" '
        '"${UNITS_DIR:-deploy}" "${CI:-github}" "${UV_WRAPPER:-}"; '
        'for job in "${CI_JOBS[@]}"; do printf "%s\\n" "$job"; done'
    )
    hooks = repo / "scripts" / "deploy_hooks.sh"
    lines = subprocess.run(
        ["bash", "-c", script, "_", str(hooks)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    return {
        "project": lines[0],
        "service_dir": lines[1],
        "units_dir": lines[2],
        "ci": lines[3],
        "uv_wrapper": lines[4],
        "ci_jobs": lines[5:],
    }


class Harness:
    """A temp origin, checkout, deploy root, host tree and stubbed PATH, from *repo*.

    ``main`` lists origin/main's commits, the tip last. The root is
    ``<tmp>/srv/<PROJECT>``; the host's units are under ``<tmp>/host``.
    """

    #: The build a unit serves, as a value in a :meth:`health` body.
    BUILD = BUILD

    def __init__(self, repo: Path, tmp: Path) -> None:
        require_linux_tools()
        self.repo = Path(repo)
        self.tmp = Path(tmp)
        self.config = hooks_config(self.repo)
        self.project = self.config["project"]
        self.prefix = self.project.upper().replace("-", "_")
        self.origin = self.tmp / "origin.git"
        self.checkout = self.tmp / "checkout"
        self.root = self.tmp / "srv" / self.project
        self.host = self.tmp / "host"
        self.unit_dir = self.host / "etc" / "systemd" / "system"
        self.proc = self.host / "proc"
        self.state = self.tmp / "state"
        self.fake = self.tmp / "fake"
        self.stubs = self.tmp / "stubs"
        self.log = self.tmp / "calls.log"
        self.owned = self.tmp / "root-owned"
        self.units_rel = Path(self.config["service_dir"]) / self.config["units_dir"]
        for d in (self.root, self.stubs, self.fake / "ci", self.state, self.proc):
            d.mkdir(parents=True)
        self.unit_dir.mkdir(parents=True)
        for name in ("health.tsv", "health-on.tsv", "journal.tsv", "runs.tsv"):
            (self.fake / name).touch()
        jobs = [
            {"name": n, "status": "completed", "conclusion": "success"}
            for n in self.config["ci_jobs"]
        ]
        (self.fake / "ci" / "default-jobs.json").write_text(json.dumps({"jobs": jobs}))
        self.log.touch()
        self.owned.write_text(f"D {self.root}\n")
        self.root.chmod(0o555)
        self._stubs()
        self.main = [self._seed()]
        self._host()

    # --- building the world ---------------------------------------------------

    def _stubs(self) -> None:
        stat_bin = shutil.which("stat") or "/usr/bin/stat"
        for name, body in (
            ("uv", STUB_UV),
            ("sudo", STUB_SUDO),
            ("curl", STUB_CURL),
            ("gh", STUB_GH),
            ("logger", STUB_LOGGER),
            ("getent", STUB_GETENT),
            ("systemctl", STUB_SYSTEMCTL),
            ("journalctl", STUB_JOURNALCTL),
            ("stat", STUB_STAT.replace("@STAT@", stat_bin)),
            ("fake-python", STUB_PYTHON),
        ):
            self.stub(name, body)

    def _files(self) -> list[str]:
        """The repo's working tree as git sees it: no submodule, nothing ignored."""
        wanted = ["-z", "--cached", "--others", "--exclude-standard"]
        listed = git(self.repo, "ls-files", *wanted)
        staged = git(self.repo, "ls-files", "-s").splitlines()
        gitlinks = {s.split("\t", 1)[1] for s in staged if s.startswith("160000")}
        return [f for f in listed.split("\0") if f and f not in gitlinks]

    def _seed(self) -> str:
        if not (self.repo / "scripts" / "deploy.sh").is_file():
            missing = self.repo / "scripts" / "deploy.sh"
            raise FileNotFoundError(f"{missing}: install the core first")
        git(self.tmp, "init", "-q", "--bare", "-b", "main", str(self.origin))
        git(self.tmp, "clone", "-q", str(self.origin), str(self.checkout))
        # The empty clone's branch is main, whatever init.defaultBranch says.
        git(self.checkout, "symbolic-ref", "HEAD", "refs/heads/main")
        for rel in self._files():
            source = self.repo / rel
            if not source.exists() and not source.is_symlink():
                continue  # deleted in the working tree
            dest = self.checkout / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            if source.is_symlink():
                dest.symlink_to(os.readlink(source))
            elif source.is_file():
                shutil.copy2(source, dest)
        lock = self.checkout / self.config["service_dir"] / "uv.lock"
        if not lock.exists():
            lock.parent.mkdir(parents=True, exist_ok=True)
            lock.write_text(UV_LOCK)
        if self.config["uv_wrapper"]:
            wrapper = self.checkout / self.config["uv_wrapper"]
            wrapper.parent.mkdir(parents=True, exist_ok=True)
            wrapper.write_text(STUB_WRAPPER)
            wrapper.chmod(0o755)
        units = self.checkout / self.units_rel
        for path in units.rglob("*") if units.is_dir() else ():
            if path.is_file() and not path.is_symlink():
                path.write_text(self.rehome(path.read_text()))
        return self._commit(self.checkout, "harness: the repo's tree", push=True)

    def _commit(self, clone: Path, label: str, push: bool) -> str:
        git(
            clone,
            "-c",
            "user.email=harness@example.com",
            "-c",
            "user.name=harness",
            "add",
            "-A",
        )
        git(
            clone,
            "-c",
            "user.email=harness@example.com",
            "-c",
            "user.name=harness",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            label,
        )
        if push:
            git(clone, "push", "-q", "origin", "main")
        return git(clone, "rev-parse", "HEAD")

    def _host(self) -> None:
        """The host after the operator's one-time steps: every unit installed as
        the tree has it, each with [Install] enabled, each enabled long-running
        service running."""
        (self.state / "next-pid").write_text("100")
        enabled = []
        pattern = re.compile(UNIT_NAME.format(p=re.escape(self.project)))
        units = self.checkout / self.units_rel
        for path in sorted(units.iterdir()) if units.is_dir() else ():
            if not (path.is_file() and pattern.match(path.name)):
                continue
            text = path.read_text()
            (self.unit_dir / path.name).write_text(text)
            if "[Install]" in text and "@" not in path.name:
                enabled.append(path.name)
        (self.state / "enabled").write_text("".join(f"{n}\n" for n in enabled))
        for name in enabled:
            text = (self.unit_dir / name).read_text()
            if name.endswith(".service") and "Type=oneshot" not in text.splitlines():
                self.start(name)
        #: Every User= a unit names, as ``getent passwd`` finds them.
        self.users: set[str] = set()
        for path in self.unit_dir.iterdir():
            self._add_users(path.read_text())

    def _add_users(self, text: str) -> None:
        self.users |= set(re.findall(r"^User=(\S+)$", text, flags=re.M))

    def rehome(self, text: str) -> str:
        """*text* with ``/srv/<PROJECT>`` as this harness's root."""
        srv = rf"/srv/{re.escape(self.project)}(?![\w.-])"
        return re.sub(srv, str(self.root), text)

    # --- the world, from a test -----------------------------------------------

    def stub(self, name: str, body: str) -> None:
        """Put (or replace) a command on the stubbed PATH: *body* is its script."""
        path = self.stubs / name
        path.write_text(body)
        path.chmod(0o755)

    def health(
        self, url: str, unit: str, field: str = "revision", *, body: dict | None = None
    ) -> None:
        """``verify_http_health <url> <want> [<jq>]``: answers while *unit* runs.

        ``{"status": "ok", <field>: <the served build>}``, or *body* as given,
        each value that is :attr:`BUILD`, at any depth, being the served build.
        A URL's first call wins; :meth:`health_on` changes its answer for a build.
        """
        if body is not None and field != "revision":
            raise ValueError(f"health({url}): a body names its own field, not field=")
        table = (self.fake / "health.tsv").read_text().splitlines()
        if body is not None and url in {line.split("\t")[0] for line in table}:
            raise ValueError(f"health({url}): already registered; see health_on()")
        row = [url, unit, field]
        # JSON escapes a tab and a newline, so a row stays one line of four fields.
        row += [] if body is None else [json.dumps(body)]
        with (self.fake / "health.tsv").open("a") as f:
            f.write("\t".join(row) + "\n")

    def health_on(self, build: str, url: str, body: dict | None) -> None:
        """*url* answers *body* on *build* alone (a sha or a sha12), up but wrong;
        ``None`` refuses the connection. The last call for a build and URL wins."""
        table = (self.fake / "health.tsv").read_text().splitlines()
        if url not in {line.split("\t")[0] for line in table}:
            raise ValueError(f"health_on({url}): register it with health() first")
        with (self.fake / "health-on.tsv").open("a") as f:
            f.write(f"{self.build(build)}\t{url}\t{json.dumps(body)}\n")

    def journal(self, unit: str, message: str) -> None:
        """``verify_next_tick <unit> <want> <message>``: each tick logs *message*."""
        with (self.fake / "journal.tsv").open("a") as f:
            f.write(f"{unit}\t{message}\n")

    def forced_run(self, unit: str, state_file: Path | str) -> None:
        """``verify_forced_run``: a forced start of *unit* writes *state_file*."""
        with (self.fake / "runs.tsv").open("a") as f:
            f.write(f"{unit}\t{state_file}\n")

    def ci_answers(self, *answers: list[dict] | str) -> None:
        """GitHub's runs for the CI gate, one per poll, the last repeating."""
        for n, runs in enumerate(answers):
            if not isinstance(runs, str):
                runs = json.dumps({"workflow_runs": runs})
            body = runs
            (self.fake / "ci" / f"runs-{n}.json").write_text(body)

    def start(self, name: str) -> None:
        """*name* runs now, as systemd started it before this deploy."""
        n = int((self.state / "next-pid").read_text()) + 1
        (self.state / "next-pid").write_text(str(n))
        (self.state / f"{name}.pid").write_text(f"{n}\n")
        (self.state / f"{name}.active").write_text("active\n")

    def uninstall(self, name: str) -> None:
        """*name* is not on the host: this deploy, or a hook, adds it."""
        (self.unit_dir / name).unlink(missing_ok=True)
        enabled = self.state / "enabled"
        kept = [x for x in enabled.read_text().splitlines() if x != name]
        enabled.write_text("".join(f"{x}\n" for x in kept))

    def push(self, files: dict[str, str | None] | None = None) -> str:
        """Commit *files* (repo-relative; ``None`` deletes) on origin/main and push,
        from a clone of its own. A file under UNITS_DIR is rehomed. Returns the sha."""
        pusher = self.tmp / "pusher"
        if not pusher.exists():
            git(self.tmp, "clone", "-q", str(self.origin), str(pusher))
        git(pusher, "fetch", "-q", "origin")
        git(pusher, "switch", "-q", "-C", "main", "origin/main")
        files = dict(files or {})
        files.setdefault(".harness-push", f"{len(self.main)}\n")
        for rel, body in files.items():
            path = pusher / rel
            if body is None:
                path.unlink()
                continue
            if Path(rel).is_relative_to(self.units_rel):
                body = self.rehome(body)
                self._add_users(body)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
        sha = self._commit(pusher, "harness: pushed", push=True)
        git(self.checkout, "fetch", "-q", "origin")
        self.main.append(sha)
        return sha

    def deploy(self, *args: str, **fake: str) -> subprocess.CompletedProcess:
        """``scripts/deploy.sh <args>`` from the checkout, *fake* playing failures."""
        p = self.prefix
        env = clean_env(
            {
                "PATH": f"{self.stubs}:{os.environ['PATH']}",
                "HOME": str(self.tmp),
                f"{p}_DEPLOY_ROOT": str(self.root),
                f"{p}_DEPLOY_HOST": str(self.host),
                f"{p}_DEPLOY_VERIFY_SECONDS": "2",
                f"{p}_DEPLOY_TICK_SECONDS": "5",
                f"{p}_DEPLOY_RUN_WAIT_SECONDS": "5",
                f"{p}_DEPLOY_POLL_SECONDS": "0",
                f"{p}_DEPLOY_CI_POLL_SECONDS": "0",
                "FAKE_LOG": str(self.log),
                "FAKE_DIR": str(self.fake),
                "FAKE_STATE": str(self.state),
                "FAKE_STUBS": str(self.stubs),
                "FAKE_ROOT_OWNED": str(self.owned),
                "FAKE_UNIT_DIR": str(self.unit_dir),
                "FAKE_PROC": str(self.proc),
                "FAKE_USERS": " ".join(sorted(self.users)),
                # The caller's shell may hold real ones (an agent's GH_TOKEN).
                "DEPLOY_GITHUB_TOKEN": "harness-stand-in",
                "GH_TOKEN": "",
                "GITHUB_TOKEN": "",
                **fake,
            }
        )
        for path in self.state.glob("*.polls"):
            path.unlink()
        (self.fake / "ci" / "polls").write_text("0")
        argv = [str(self.checkout / "scripts" / "deploy.sh"), *args]
        return subprocess.run(
            argv,
            cwd=self.tmp,
            env=env,
            capture_output=True,
            text=True,
            timeout=600,
        )

    # --- reading it back --------------------------------------------------------

    def build(self, sha: str) -> str:
        """The sha12 the core names a release by."""
        return git(self.checkout, "rev-parse", "--short=12", sha)

    def release(self, sha: str) -> Path:
        return self.root / "releases" / self.build(sha)

    def release_file(self, build: str, rel: str) -> str | None:
        path = self.root / "releases" / build / rel
        return path.read_text() if path.exists() else None

    def target(self, name: str = "live") -> str | None:
        """Where the *name* link points, or ``None`` before its first deploy."""
        link = self.root / name
        return os.readlink(link) if link.is_symlink() else None

    def installed(self, name: str) -> str | None:
        path = self.unit_dir / name
        return path.read_text() if path.exists() else None

    def enabled(self) -> list[str]:
        return (self.state / "enabled").read_text().split()

    def active(self, name: str) -> bool:
        path = self.state / f"{name}.active"
        return path.exists() and path.read_text().strip() == "active"

    def calls(self) -> list[str]:
        """Every stubbed call, in order: ``sudo <cmd>``, ``systemctl <cmd>``, ..."""
        return self.log.read_text().splitlines()

    def reset_log(self) -> None:
        self.log.write_text("")

    def cleanup(self) -> None:
        """Make the read-only tree writable again, so the temp directory can go."""
        if self.root.exists():
            for path in [self.root, *self.root.rglob("*")]:
                if not path.is_symlink():
                    path.chmod(path.stat().st_mode | stat.S_IWUSR)
