"""This repo's deploy hooks, run through its installed core (deploying-releases, #640).

Written once by deploying-releases' ``install.sh --harness``; the repo owns it
after. ``deploy_harness.py`` beside it is the installed harness, never edited
here: it builds a throwaway origin, checkout, deploy root and host from this
repo's own tree, with stubs for systemd, sudo, uv and GitHub, and runs
``scripts/deploy.sh`` there with these hooks.

What to write: a few lines per hook. Register the fake each verify helper
needs in the ``harness`` fixture, then, per case, the world and the outcome:
the deploy exits 0 and live is on the build, or, given a failure, it switches
back with exit 1. ``deploy_harness.py``'s docstring lists the ``FAKE_*``
failures. Linux only, as the core is: elsewhere these skip, loudly, and
``GNUBIN_REQUIRED=1`` makes that a failure (set it in a Linux CI job).
"""

from __future__ import annotations

import hashlib
import importlib.util
import re
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
HARNESS = HERE / "deploy_harness.py"
MARK_SHA = "# deploying-releases-harness-sha256: "


def _load():
    """By path, so no package layout under tests/ is assumed."""
    spec = importlib.util.spec_from_file_location("deploy_harness", HARNESS)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


deploy_harness = _load()


HEALTH = "http://localhost:8000/api/v1/health"
# A DSN with a password, so a test can prove it never reaches argv.
DSN = "postgresql+asyncpg://wslcb:s3cret-pw@localhost/wslcb"

# The release venv's python, for this repo's hooks: schema_state answers
# $FAKE_SCHEMA in turn (a space-separated list of exit codes, the last
# repeating; 0 by default), alembic upgrade fails given FAKE_UPGRADE_FAIL, and
# post_build_check's head count fails given FAKE_HEADS. Anything else is the
# harness's own fake-python.
HOOKS_PYTHON = r"""#!/usr/bin/env bash
args=" $* "
case "$args" in
  *" -m wslcb_licensing_tracker.schema_state "*)
    echo "python $PWD $*" >> "$FAKE_LOG"
    [[ "${CO_WSLCB_LICENSING_TRACKER_DATABASE_URL:-}" == postgresql* ]] || exit 2
    n="$(cat "$FAKE_DIR/schema-polls" 2>/dev/null || echo 0)"
    echo $((n + 1)) > "$FAKE_DIR/schema-polls"
    read -ra codes <<<"${FAKE_SCHEMA:-0}"
    ((n < ${#codes[@]})) || n=$((${#codes[@]} - 1))
    exit "${codes[$n]}" ;;
  *" -m alembic upgrade head "*)
    echo "python $PWD $*" >> "$FAKE_LOG"
    [[ -z "${FAKE_UPGRADE_FAIL:-}" ]] ;
    exit $? ;;
  *get_heads*)
    echo "python $PWD -c <heads>" >> "$FAKE_LOG"
    [[ -z "${FAKE_HEADS:-}" ]] || { echo "Alembic heads [a, b], not one" >&2; exit 1; }
    exit 0 ;;
esac
exec "$FAKE_STUBS/fake-python-base" "$@"
"""

# systemctl, with FAKE_INFLIGHT task units listed as running.
INFLIGHT_SYSTEMCTL = r"""#!/usr/bin/env bash
if [[ "$1" == list-units && -n "${FAKE_INFLIGHT:-}" ]]; then
  echo "systemctl $*" >> "$FAKE_LOG"
  for u in $FAKE_INFLIGHT; do echo "$u loaded active running task"; done
  exit 0
fi
exec "$FAKE_STUBS/systemctl-base" "$@"
"""


def _wrap(h, name: str, body: str) -> None:
    """Keep the harness's *name* as <name>-base, then wrap it."""
    (h.stubs / name).rename(h.stubs / f"{name}-base")
    h.stub(name, body)


def env_files(h, app: dict[str, str], backup: dict[str, str]) -> None:
    """/etc/<PROJECT>/.env and backup.env on the harness's host."""
    etc = h.host / "etc" / h.project
    etc.mkdir(parents=True, exist_ok=True)
    for name, values in ((".env", app), ("backup.env", backup)):
        (etc / name).write_text("".join(f"{k}={v}\n" for k, v in values.items()))


@pytest.fixture
def harness(tmp_path):
    h = deploy_harness.Harness(REPO, tmp_path)
    # The app nests its build at data.build (api_routes.health).
    body = {"ok": True, "message": "ok", "data": {"db": "ok", "build": h.BUILD}}
    h.health(HEALTH, f"{h.project}-web.service", body=body)
    _wrap(h, "fake-python", HOOKS_PYTHON)
    _wrap(h, "systemctl", INFLIGHT_SYSTEMCTL)
    data = tmp_path / "var" / "lib" / h.project / "data"
    data.mkdir(parents=True)
    h.data_dir = data
    env_files(
        h,
        {
            "CO_WSLCB_LICENSING_TRACKER_DATABASE_URL": DSN,
            "CO_WSLCB_LICENSING_TRACKER_DATA_DIR": str(data),
        },
        {"CO_WSLCB_LICENSING_TRACKER_DATA_DIR": str(data)},
    )
    yield h
    h.cleanup()


def long_running(h) -> list[str]:
    """The enabled services the core restarts: not a template, not a oneshot."""
    return [
        name
        for name in h.enabled()
        if name.endswith(".service")
        and "@" not in name
        and "Type=oneshot" not in (h.installed(name) or "").splitlines()
    ]


def test_the_harness_is_unedited():
    text = HARNESS.read_text()
    match = re.search(rf"^{re.escape(MARK_SHA)}(\w+)$", text, flags=re.MULTILINE)
    assert match, "deploy_harness.py has no marker: run install.sh --harness"
    zeroed = text.replace(match.group(0), MARK_SHA + "0" * 64, 1)
    assert hashlib.sha256(zeroed.encode()).hexdigest() == match.group(1), (
        "tests/deploy/deploy_harness.py was edited by hand: raise the change on "
        "gregoryfoster/skills, then install.sh --harness"
    )


def test_a_deploy_of_main_verifies(harness):
    result = harness.deploy()
    assert result.returncode == 0, result.stdout + result.stderr
    build = harness.build(harness.main[-1])
    linked = [harness.target(t) for t in ("dev", "live")]
    assert any(linked), "the deploy switched no target"
    assert all(link.endswith(f"releases/{build}") for link in linked if link)


def test_a_service_that_dies_on_the_new_build_switches_back(harness):
    if not long_running(harness):
        pytest.skip("no enabled long-running service: nothing restarts to die")
    assert harness.deploy().returncode == 0
    before = [harness.target(t) for t in ("dev", "live")]
    sha = harness.push()
    result = harness.deploy(FAKE_DIES_ON=harness.build(sha))
    assert result.returncode == 1, result.stdout + result.stderr
    assert [harness.target(t) for t in ("dev", "live")] == before


# --- this repo's hooks --------------------------------------------------------


def _python(h, needle: str) -> list[str]:
    return [c for c in h.calls() if c.startswith("python ") and needle in c]


def test_the_web_verifies_on_its_nested_build(harness):
    result = harness.deploy()
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"{HEALTH} answers on {harness.build(harness.main[-1])}" in result.stdout + result.stderr


def test_the_next_deploy_proves_a_build_left_unproved(harness):
    """Core version 4 (#367): live already names the build, but the web still runs
    the old one, as after an interrupted deploy. Version 3 exited 0 there, having
    restarted and checked nothing."""
    assert harness.deploy().returncode == 0
    build = harness.build(harness.push())
    left = harness.deploy("--no-restart")
    assert left.returncode == 0, left.stdout + left.stderr
    assert harness.target() == f"releases/{build}"
    harness.reset_log()
    result = harness.deploy()
    out = result.stdout + result.stderr
    assert result.returncode == 0, out
    web = f"{harness.project}-web.service"
    assert [c for c in harness.calls() if c.startswith("sudo systemctl restart") and web in c], out
    assert f"{HEALTH} answers on {build}" in out
    assert not (harness.root / "live.unproved").is_symlink()


def test_the_deploy_asks_github_with_the_shells_gh_token(harness):
    """CI_AUTH=token (#308): the anonymous quota is shared, and often used up."""
    pat = "stand-in-pat"
    result = harness.deploy(DEPLOY_GITHUB_TOKEN="", GH_TOKEN=pat)
    out = result.stdout + result.stderr
    assert result.returncode == 0, out
    assert "(GitHub asked with GH_TOKEN)" in out
    assert pat not in out + harness.log.read_text()


def test_a_shell_with_no_token_is_refused_before_the_build(harness):
    """Never an anonymous request instead: a bare shell's rollback says why."""
    result = harness.deploy(DEPLOY_GITHUB_TOKEN="")
    assert result.returncode == 1, result.stdout + result.stderr
    assert "neither DEPLOY_GITHUB_TOKEN nor GH_TOKEN is set" in result.stdout + result.stderr
    assert not harness.release(harness.main[-1]).exists()
    assert not [c for c in harness.calls() if "api.github.com" in c]


def test_a_current_database_is_not_upgraded(harness):
    result = harness.deploy()
    assert result.returncode == 0, result.stdout + result.stderr
    assert _python(harness, "schema_state --expect-database wslcb")
    assert not _python(harness, "alembic upgrade")


def test_a_database_behind_is_upgraded_then_rechecked(harness):
    result = harness.deploy(FAKE_SCHEMA="3 0")
    assert result.returncode == 0, result.stdout + result.stderr
    calls = [c for c in harness.calls() if c.startswith("python ") and " -m " in c]
    kinds = [("upgrade" if "alembic" in c else "state") for c in calls if "compileall" not in c]
    assert kinds == ["state", "upgrade", "state"], calls
    release = harness.release(harness.main[-1])
    assert all(c.split()[1] == str(release) for c in _python(harness, "alembic"))


def test_a_database_still_behind_after_the_upgrade_says_so(harness):
    result = harness.deploy(FAKE_SCHEMA="3 3")
    assert result.returncode == 1
    assert "still behind" in result.stdout + result.stderr


def test_the_dsn_reaches_the_migration_by_env_never_argv(harness):
    assert harness.deploy(FAKE_SCHEMA="3 0").returncode == 0
    assert "s3cret-pw" not in harness.log.read_text()


@pytest.mark.parametrize(
    "fake",
    [{"FAKE_SCHEMA": "2"}, {"FAKE_SCHEMA": "3", "FAKE_UPGRADE_FAIL": "1"}, {"FAKE_SCHEMA": "3 3"}],
)
def test_a_migration_that_fails_switches_nothing(harness, fake):
    result = harness.deploy(**fake)
    assert result.returncode == 1, result.stdout + result.stderr
    assert "nothing switched" in result.stderr + result.stdout
    assert harness.target("live") is None


def test_no_dsn_in_the_env_file_refuses_the_migration(harness):
    env_files(
        harness,
        {"CO_WSLCB_LICENSING_TRACKER_DATA_DIR": str(harness.data_dir)},
        {"CO_WSLCB_LICENSING_TRACKER_DATA_DIR": str(harness.data_dir)},
    )
    result = harness.deploy()
    assert result.returncode == 1
    assert "no CO_WSLCB_LICENSING_TRACKER_DATABASE_URL" in result.stdout + result.stderr
    assert not _python(harness, "-m wslcb_licensing_tracker.schema_state")


def test_a_task_in_flight_refuses_the_switch(harness):
    unit = f"{harness.project}-task@scrape.service"
    result = harness.deploy(FAKE_INFLIGHT=unit)
    assert result.returncode == 1
    assert "1 wslcb-licensing-tracker-task@ unit(s) in flight" in result.stdout + result.stderr
    assert harness.target("live") is None
    assert not _python(harness, "-m wslcb_licensing_tracker.schema_state")


def test_two_heads_refuse_the_build(harness):
    result = harness.deploy(FAKE_HEADS="1")
    assert result.returncode == 1
    assert "post_build_check failed" in result.stdout + result.stderr
    assert harness.target("live") is None


@pytest.mark.parametrize(
    ("app", "backup", "says"),
    [
        (None, None, "must be set, and the same"),
        ("{data}", "{data}/other", "must be set, and the same"),
        ("relative/data", "relative/data", "must be absolute and outside the releases"),
        ("{root}/data", "{root}/data", "must be absolute and outside the releases"),
        ("{data}/missing", "{data}/missing", "is not a directory this user can write"),
    ],
    ids=["unset", "differ", "relative", "in-root", "missing"],
)
def test_a_bad_data_dir_refuses_the_switch(harness, app, backup, says):
    def values(v):
        if v is None:
            return {}
        v = v.format(data=harness.data_dir, root=harness.root)
        return {"CO_WSLCB_LICENSING_TRACKER_DATA_DIR": v}

    env_files(
        harness, {"CO_WSLCB_LICENSING_TRACKER_DATABASE_URL": DSN, **values(app)}, values(backup)
    )
    result = harness.deploy()
    assert result.returncode == 1
    assert says in result.stdout + result.stderr
    assert harness.target("live") is None


def test_a_missing_backup_env_refuses_the_switch(harness):
    (harness.host / "etc" / harness.project / "backup.env").unlink()
    result = harness.deploy()
    assert result.returncode == 1
    assert "cannot read" in result.stdout + result.stderr


@pytest.mark.parametrize("quote", ['"', "'"])
def test_quoted_values_read_as_systemd_reads_them(harness, quote):
    """EnvironmentFile= strips one pair of quotes; so do the hooks (CR 1)."""
    data = f"{quote}{harness.data_dir}{quote}"
    env_files(
        harness,
        {
            "CO_WSLCB_LICENSING_TRACKER_DATABASE_URL": f"{quote}{DSN}{quote}",
            "CO_WSLCB_LICENSING_TRACKER_DATA_DIR": data,
        },
        {"CO_WSLCB_LICENSING_TRACKER_DATA_DIR": str(harness.data_dir)},
    )
    result = harness.deploy()
    assert result.returncode == 0, result.stdout + result.stderr
