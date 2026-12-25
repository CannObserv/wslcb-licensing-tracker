# scripts/deploy_hooks.sh — this repo's half of its release deploy (#297).
#
# Sourced by scripts/deploy.sh, the deploying-releases core
# (gregoryfoster/skills#372), which is installed, never edited here. This file is
# the repo's own: its configuration, and the hooks it needs. Every variable has a
# default in the core and every hook a default that does nothing (verify's:
# "no check for this unit"). The contract, each hook's arguments and exit codes:
# deploying-releases' references/hook-contract.md. The decisions behind each
# value: docs/plans/2026-12-17-297-releases.md.
#
# A hook runs in a subshell with errexit on, from the directory the core names.
# Return non-zero to refuse (before the switch) or fail (after it).
#
# Every variable below is read by the core, which sources this file.
# shellcheck shell=bash disable=SC2034

# --- configuration -------------------------------------------------------------

# The unit prefix: wslcb-licensing-tracker-*.service|.timer in infra/ (decision
# 5: the units were renamed to match). Also the journald tag
# (wslcb-licensing-tracker-deploy), the root (/srv/wslcb-licensing-tracker) and
# the core's knobs (WSLCB_LICENSING_TRACKER_DEPLOY_*).
PROJECT="wslcb-licensing-tracker"

SERVICE_DIR=.
UNITS_DIR=infra

# Asked with the deploying shell's GH_TOKEN (or DEPLOY_GITHUB_TOKEN, used
# first): other hosts share this one's address, and so its anonymous 60 requests
# an hour (#308). A shell with neither is refused. Every main commit is a PR
# merge commit, whose push run has gate, attest, test and browser (test runs in
# full: a merge commit is never attested, #287). `browser` is #306's: a commit
# merged before it has no such job, so rolling back past it needs --skip-ci.
CI=github
CI_AUTH=token
CI_WORKFLOW=ci.yml
GITHUB_REPO="CannObserv/wslcb-licensing-tracker"
CI_JOBS=(gate attest test browser)

PYTHON=/usr/bin/python3.12
UV_WRAPPER=
SOURCE_DIRS=(src)
# The web app, the CLI every task unit runs, and the migrate hook's probe.
IMPORT_MODULES=(wslcb_licensing_tracker.app wslcb_licensing_tracker.cli wslcb_licensing_tracker.schema_state)
# The build as the app reports it (/api/v1/health data.build), not the core's
# own read of REVISION: a release whose app can't see its REVISION is refused.
REVISION_PROBE='from wslcb_licensing_tracker.config import get_build_id; print(get_build_id())'
# Committed, never built: a release without them serves an unstyled site.
REQUIRED_ARTIFACTS=(static/css/tailwind.css static/js/htmx.min.js alembic.ini)

# Every file under infra/ that isn't a unit: installed by hand, compared after
# every deploy (tests/deploy/test_deploy_units.py holds that the list is whole).
HOST_CONFIGS=(
  "wslcb-licensing-tracker-task@classify-entities.service.d/checkin.conf=/etc/systemd/system/wslcb-licensing-tracker-task@classify-entities.service.d/checkin.conf"
  "wslcb-licensing-tracker-task@compress-stragglers.service.d/override.conf=/etc/systemd/system/wslcb-licensing-tracker-task@compress-stragglers.service.d/override.conf"
  "wslcb-licensing-tracker-task@import-relayed.service.d/timeout.conf=/etc/systemd/system/wslcb-licensing-tracker-task@import-relayed.service.d/timeout.conf"
  "wslcb-licensing-tracker-task@renew-addresses.service.d/timeout.conf=/etc/systemd/system/wslcb-licensing-tracker-task@renew-addresses.service.d/timeout.conf"
  "wslcb-licensing-tracker-task@scrape.service.d/checkin.conf=/etc/systemd/system/wslcb-licensing-tracker-task@scrape.service.d/checkin.conf"
  "default-earlyoom=/etc/default/earlyoom"
  "githubcli-archive-keyring.asc=/etc/apt/keyrings/githubcli-archive-keyring.asc"
  "journald.conf.d/wslcb.conf=/etc/systemd/journald.conf.d/wslcb.conf"
  "needrestart.conf.d/wslcb.conf=/etc/needrestart/conf.d/wslcb.conf"
  "nodesource-repo.gpg.asc=/etc/apt/keyrings/nodesource.asc"
  "preferences.d-github-cli=/etc/apt/preferences.d/github-cli"
  "preferences.d-nodesource=/etc/apt/preferences.d/nodesource"
  "preferences.d-tailscale=/etc/apt/preferences.d/tailscale"
  "sources.list.d-github-cli.sources=/etc/apt/sources.list.d/github-cli.sources"
  "sources.list.d-nodesource.sources=/etc/apt/sources.list.d/nodesource.sources"
  # 0444, not 0440 (decision 8): the core compares it as exedev.
  "sudoers.d-wslcb-healthcheck=/etc/sudoers.d/wslcb-healthcheck"
  "sysctl.d-60-wslcb-memory.conf=/etc/sysctl.d/60-wslcb-memory.conf"
  "system.conf.d/zz-cannobserv-log-target.conf=/etc/systemd/system.conf.d/zz-cannobserv-log-target.conf"
  "system.slice.d-10-wslcb-memory.conf=/etc/systemd/system/system.slice.d/10-wslcb-memory.conf"
)
DERIVED_CONFIGS=()
# Empty on purpose. The drift timer goes on by hand, after its key and the host
# configs: enabled by a deploy, its first check-in could be an alert, and an
# alert pages even while the monitor is disabled (docs/DRIFT.md).
ENABLE_NEW=()
KEEP=5

# --- hooks -------------------------------------------------------------------

# In the release: one Alembic head, or schema_state can't say behind or ahead.
post_build_check() {
  .venv/bin/python -I -B -c 'import sys
from alembic.script import ScriptDirectory
heads = sorted(ScriptDirectory("alembic").get_heads())
sys.exit(0 if len(heads) == 1 else f"post_build_check: Alembic heads {heads}, not one")'
}

# From the checkout, before migrate: nothing in flight, and DATA_DIR named
# where both env files agree, writable, outside the releases (decision 7).
pre_switch_check() { # <target>
  local etc busy app backup
  # The patching knob's own inflight count: a migration never runs under a
  # scrape, and no task is mid-run when its unit file changes.
  busy="$(systemctl list-units "$PROJECT-task@*" --state=activating,active,deactivating --no-legend | wc -l)"
  if ((busy > 0)); then
    say "pre_switch_check: $busy $PROJECT-task@ unit(s) in flight; deploy again when they finish"
    return 1
  fi
  # /etc/<PROJECT> on the host the core deploys to (a test's tree under its HOST).
  etc="${UNIT_DIR%/etc/systemd/system}/etc/$PROJECT"
  if [[ ! -r "$etc/.env" || ! -r "$etc/backup.env" ]]; then
    say "pre_switch_check: cannot read $etc/.env and $etc/backup.env"
    return 1
  fi
  # One pair of surrounding quotes stripped, as systemd's EnvironmentFile= does.
  app="$(sed -nE "s/^CO_WSLCB_LICENSING_TRACKER_DATA_DIR=([\"']?)(.*)\\1\$/\\2/p" "$etc/.env" | tail -n 1)"
  backup="$(sed -nE "s/^CO_WSLCB_LICENSING_TRACKER_DATA_DIR=([\"']?)(.*)\\1\$/\\2/p" "$etc/backup.env" | tail -n 1)"
  if [[ -z "$app" || "$app" != "$backup" ]]; then
    say "pre_switch_check: CO_WSLCB_LICENSING_TRACKER_DATA_DIR must be set, and the same, in" \
      "$etc/.env (${app:-unset}) and $etc/backup.env (${backup:-unset})"
    return 1
  fi
  if [[ "$app" != /* || "$app" == /srv/* || "$app" == "$ROOT"/* ]]; then
    say "pre_switch_check: DATA_DIR $app must be absolute and outside the releases"
    return 1
  fi
  if [[ ! -d "$app" || ! -w "$app" ]]; then
    say "pre_switch_check: DATA_DIR $app is not a directory this user can write"
    return 1
  fi
}

# From the checkout, before the switch, on every deploy: the configured
# database (asserted to be wslcb, decision 9), upgraded only when behind. A
# database ahead of the release (a rollback past a migration) is left as it
# is: migrations here are expand-only, so it serves older code.
migrate() { # <target>
  local etc url rc=0
  etc="${UNIT_DIR%/etc/systemd/system}/etc/$PROJECT"
  url="$(sed -nE "s/^CO_WSLCB_LICENSING_TRACKER_DATABASE_URL=([\"']?)(.*)\\1\$/\\2/p" "$etc/.env" | tail -n 1)"
  if [[ -z "$url" ]]; then
    say "migrate: no CO_WSLCB_LICENSING_TRACKER_DATABASE_URL in $etc/.env; nothing migrated"
    return 1
  fi
  # Through the environment only: the DSN holds a password, and argv is public.
  export CO_WSLCB_LICENSING_TRACKER_DATABASE_URL="$url"
  cd "$release"
  .venv/bin/python -I -B -m wslcb_licensing_tracker.schema_state --expect-database wslcb || rc=$?
  case "$rc" in
    0) return 0 ;;
    3) ;;
    *)
      say "migrate: schema_state exited $rc for $build; nothing migrated"
      return 1
      ;;
  esac
  say "migrate: the database is behind $build; alembic upgrade head"
  .venv/bin/python -I -B -m alembic upgrade head
  rc=0
  .venv/bin/python -I -B -m wslcb_licensing_tracker.schema_state --expect-database wslcb || rc=$?
  ((rc == 0)) || say "migrate: the database is still behind $build after alembic upgrade head (schema_state $rc)"
  return "$rc"
}

# After the restart, per unit this deploy changed: 0 verified, 1 failed (the
# core switches back), 2 no check. The web reports its build as data.build.
# Oneshots are never forced: a forced backup would upload an extra dump, and
# the scrape's next tick is hours away.
verify() { # <unit> <want>
  case "$1" in
    "$PROJECT-web.service")
      verify_http_health http://localhost:8000/api/v1/health "$2" '.data.build == $want'
      ;;
    *) return 2 ;;
  esac
}
