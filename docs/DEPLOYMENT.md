# Deployment

Operations reference for the exe.dev VM deployment.

## Releases

Production runs releases, never this checkout (#297). `scripts/deploy.sh` is
deploying-releases' core, installed and never edited; `scripts/deploy_hooks.sh`
configures it. For a commit on `origin/main` whose CI passed, it:
1. builds `/srv/wslcb-licensing-tracker/releases/<sha12>`: a read-only `git archive`, its own `.venv` (no dev group), `REVISION` last; one Alembic head;
2. refuses while a `wslcb-licensing-tracker-task@` unit runs, or unless `…_DATA_DIR` names the same writable directory, outside `/srv`, in `.env` and `backup.env`;
3. migrates the database `/etc/wslcb-licensing-tracker/.env` names, when it is behind (`python -m wslcb_licensing_tracker.schema_state`: asserts `wslcb`; the DSN goes by env, never argv);
4. links `live` to the release, installs the units that differ, restarts the web, and checks `/api/v1/health`'s `data.build`. A failure switches back.

- **Deploy or roll back:** from this checkout, outside the `quiet` ranges in `.skills/patching-hosts`:

  ```bash
  export GH_TOKEN="$(grep -m1 '^GH_TOKEN=' .env | cut -d= -f2-)"  # parsed, never sourced
  scripts/deploy.sh                # origin/main
  scripts/deploy.sh <older-sha>    # roll back
  ```

  In an emergency, when GitHub can't answer, `scripts/deploy.sh --skip-ci [<sha>]` deploys without asking whether CI passed. The journal says so.

- **How it ended (#367):** exit 0 is deployed and verified. 1 is refused, or failed and switched back to a build that answers. 4 is a service left on a build that doesn't answer, or a deploy interrupted after the switch; the message names the command to run.
- **`/srv/wslcb-licensing-tracker/live.unproved`** marks a build nobody has proved: after an exit 4, an interruption or `--no-restart`. While it is there, the next deploy restarts and verifies the services even when `live` already names that build, and the hourly drift check alerts (`unproved`, [`DRIFT.md`](DRIFT.md)). Don't remove it by hand: `scripts/deploy.sh --verify <sha12>` does, once the build answers.
- **Its GitHub token (#308):** the deploy asks GitHub whether CI passed, with that PAT (`CI_AUTH=token`). A shell without `GH_TOKEN` is refused before anything is built, a rollback included. So is an expired PAT, and the message says so: replace it in `.env`. A shipping shell needs the same export, since the ship runs the deploy. The hooks never see the token. Anonymous requests aren't used: other hosts share this one's address, and often use up its 60 an hour. A narrower token (Actions: read on this repo alone), exported as `DEPLOY_GITHUB_TOKEN`, is used first.
- **Its journal:** `journalctl -t wslcb-licensing-tracker-deploy`. Unit history from before the cutover stays under the old names (`journalctl -u wslcb-web`).
- **Data:** `/var/lib/wslcb-licensing-tracker/data`. The checkout's `data` is a link to it (`.gitignore`'s `/data`).
- **The checkout** is for dev: `uv run`, the gate, worktrees. No unit runs it.

## Services

| Service | Purpose |
|---|---|
| `wslcb-licensing-tracker-web.service` | uvicorn on port 8000; `ExecStartPost` polls `/api/v1/health` up to 20×(3 s) |
| `wslcb-licensing-tracker-scraper.timer` | Fires twice daily at 12:30 AM and 6:30 AM Pacific, ±5 min jitter; each run checks in to co-status ([`MONITORING.md`](MONITORING.md), #196) |
| `wslcb-licensing-tracker-task@.service` | Systemd template for oneshot tasks; instance name = CLI subcommand |
| `wslcb-licensing-tracker-healthcheck.service` + `.timer` | curl `/api/v1/health` every 5 min; restarts `wslcb-licensing-tracker-web` on failure. Liveness only; a stale scrape stays 200 (#197) |
| `wslcb-licensing-tracker-address-validation.timer` | Daily `renew-addresses` (new, due and early renewals; #195), 2:00 AM Pacific, ±5 min jitter. Weekly `backfill-addresses` before #195 |
| `wslcb-licensing-tracker-entity-classification.timer` | Weekly Jev classification, Sunday 4:00 AM Pacific ±5 min; the classify monitor's dead-man (#207). Installed from [`MONITORING.md`](MONITORING.md), not the copy block |
| `wslcb-licensing-tracker-compress-stragglers.timer` | Weekly `ingest compress-stragglers`: gzips any uncompressed snapshot/diff left in `data/`, Sunday 3:00 AM Pacific, ±5 min jitter (#200; was #138's disk hygiene) |
| `cannobserv-disk-gc.timer` + `cannobserv-disk-headroom.timer` | The cohort's disk GC (daily 05:15 UTC) and headroom sensor (every 10 min), Provisioner's, installed by `maintaining-host-disk` under `/usr/local/lib`, configured in `/etc/cannobserv/disk-gc/` (#200): [`DISK_GC.md`](DISK_GC.md) |
| `wslcb-licensing-tracker-backup.service` + `.timer` | Nightly DB dump + `data/` archive to GCS, 08:17 AM Pacific ±10 min; dynamic user, keys as credentials, co-status dead-man check-in (#185). Install, restore and drills: [`RECOVERY.md`](RECOVERY.md) — not part of the copy block below, as it needs its key files first |
| `wslcb-licensing-tracker-drift.service` + `.timer` | Hourly: alerts when code merged to `main` waits undeployed past 8 h, or the host's units or host configs differ from the live release (#297). Enabled by hand, after its credentials: [`DRIFT.md`](DRIFT.md) |

### Task service instances

```
wslcb-licensing-tracker-task@scrape
wslcb-licensing-tracker-task@import-relayed
wslcb-licensing-tracker-task@refresh-addresses
wslcb-licensing-tracker-task@backfill-addresses
wslcb-licensing-tracker-task@renew-addresses
wslcb-licensing-tracker-task@backfill-snapshots
wslcb-licensing-tracker-task@backfill-provenance
wslcb-licensing-tracker-task@rebuild-links
wslcb-licensing-tracker-task@compress-stragglers
wslcb-licensing-tracker-task@classify-entities
```

`wslcb-licensing-tracker-task@compress-stragglers.service` additionally gets a
`wslcb-licensing-tracker-task@compress-stragglers.service.d/override.conf` drop-in (`Nice=10`,
`IOSchedulingClass=idle`) — this is genuinely idle-priority background
work, scoped to just this instance so scrape/backfill-addresses keep
default scheduling priority.

`wslcb-licensing-tracker-task@renew-addresses.service` gets a `timeout.conf` drop-in
(`TimeoutStartSec=90min`, #195): the template's timeout is infinite, and a
hung daily run would block every later firing.

`wslcb-licensing-tracker-task@scrape.service` and `wslcb-licensing-tracker-task@classify-entities.service` each get
a `checkin.conf` drop-in (the co-status check-in key, tailnet ordering, a 2 h or
1 h timeout). They are **not** in the copy block below, because each needs its
key file first; install them from [`MONITORING.md`](MONITORING.md).

`wslcb-licensing-tracker-task@import-relayed` (relay, never checks in):
[`RELAY.md`](RELAY.md).

### Sudoers rule (install once)

```bash
sudo install -m 0444 infra/sudoers.d-wslcb-healthcheck /etc/sudoers.d/wslcb-healthcheck
sudo visudo -cf /etc/sudoers.d/wslcb-healthcheck
```

Grants `exedev` passwordless `sudo /usr/bin/systemctl restart wslcb-licensing-tracker-web.service`.
`0444`, not `0440`: the deploy compares host configs as `exedev`, and sudo
refuses only a writable file (#297). Name the file: a bare `visudo -c` also
checks modes, wants `0440`, and exits 1.

## After changing service files

The unit files are the deploy's: it installs each one that differs from the
live release's copy (`tests/deploy/test_deploy_units.py` holds them equal). It
never enables a new timer, and never installs a drop-in directory or a host
config (`HOST_CONFIGS` in the hooks); it notes one that differs. Those are
by hand:

```bash
sudo cp -r infra/wslcb-licensing-tracker-task@compress-stragglers.service.d infra/wslcb-licensing-tracker-task@import-relayed.service.d \
     infra/wslcb-licensing-tracker-task@renew-addresses.service.d /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now wslcb-licensing-tracker-address-validation.timer
sudo systemctl enable --now wslcb-licensing-tracker-compress-stragglers.timer
sudo systemctl enable --now wslcb-licensing-tracker-healthcheck.timer
```

A change to `[Unit]` ordering alone (`After=`, `Wants=`) takes effect on
`daemon-reload`, so the restart can wait. `wslcb-licensing-tracker-web.service` starts after
`postgresql.service`, which Ubuntu's `postgresql@.service` clusters precede.
That's ordering only (#184; `tests/test_infra_web_unit.py`):
- There's no `Wants=`, or the healthcheck's auto-restart would start a cluster
  an operator stopped on purpose.
- There's never a `Requires=`, `BindsTo=` or `PartOf=`, because a Postgres
  restart must not stop the app.

## Memory pressure

No swap, a co-hosted prod service, and earlyoom: the budget, the configs in
`infra/`, how to verify them, and the SocratiCode pins are in
[`MEMORY_PRESSURE.md`](MEMORY_PRESSURE.md) (#175).

## OS security updates

The `patching-hosts` run (#192): its knob, needrestart's list mode,
held steps, NodeSource's Node.js, GitHub's `gh` and the after-run checks are in
[`PATCHING.md`](PATCHING.md).

## Logging

Under systemd (non-TTY), all output is JSON lines — `timestamp`, `level`, `name`, `message`. Captured by the journal. Uvicorn access/error logs routed through the same formatter.
Why every uvicorn invocation passes `--log-config`: [`LOGGING.md`](LOGGING.md).

```bash
journalctl -u wslcb-licensing-tracker-web.service -f
journalctl -u 'wslcb-licensing-tracker-task@scrape.service' -f
```

## Journal

Persistent journald (#186) and PID 1's log target (#254): installs, checks,
retention and reverts are in [`LOGGING.md`](LOGGING.md#journal).

## Address Validation

The address-validator client's key and flags, renewal TTL + pacing (#195) and
the address commands: [`ADDRESS_VALIDATION.md`](ADDRESS_VALIDATION.md).

## Entity classification (Jev)

Optional TypeSafe Jev pass (#205): `jev_client.py` is the transport,
`jev_classifier.py` the orchestration; the regex stays the fallback.
- **Vars:** `CO_WSLCB_LICENSING_TRACKER_*` in the prod `.env`. `.env.example`
  is canonical.
- **The flag:** `…_ENABLE_JEV_CLASSIFICATION`, off by default, gates *calls*
  only. Stored answers keep resolving.

**When it runs.** After each scrape, and after each relayed import that
ingested a capture. Either way, before the address backfill, and it never
fails the ingest. Also from the weekly timer, and by hand. A run:
- sends only entities with no Jev answer yet (classify once), capped per run;
- skips operator-classified entities, tombstones and noise names the purge would delete;
- skips if another run holds the advisory lock;
- writes a `classification_runs` row.

```bash
W=/srv/wslcb-licensing-tracker/live/.venv/bin/wslcb
$W db classify-entities --dry-run      # count + est. cost; no calls, flag ignored
sudo systemctl start wslcb-licensing-tracker-task@classify-entities.service  # the timer's run; fails on any failure
$W db ignore-jev [--model M] [--undo]  # reversible rollback; never bulk-delete jev rows
```

**With flags** (`--refresh-model M`, `--refresh-all`, `--ids-file PATH`: all
paid), run a transient unit. It has the key and the flag, which a shell lacks,
and outlives ssh. The one-off backfill (#210, ≈ 2,700 requests; `--limit`
above the entity count lifts the cap):

```bash
rel=$(readlink -f /srv/wslcb-licensing-tracker/live)   # the release, never python through live
sudo systemd-run --unit=wslcb-jev-backfill --uid=exedev --working-directory="$rel" \
  -p EnvironmentFile=/etc/wslcb-licensing-tracker/.env \
  "$rel/.venv/bin/python" -m wslcb_licensing_tracker.cli db classify-entities --limit 100000
```

It has no `checkin-key`, so its check-in logs as not configured (or
half-configured). That is expected: the weekly timer is the dead-man.

**Operator review (#208).** Admins get `/admin/entities/review` (flags, low
confidence, `not_a_name`; a separate *Subtype unknown* tab), a panel on each
entity page, and a dashboard section (health, spend, queue counts). Every
action is audited. **Not a name** (queue cards and the entity page) makes the
entity a tombstone (#261): its record links go at once, nothing links it
again, and the public gets a 404 for its page. *Clear manual override* links
it back: [`TOMBSTONES.md`](TOMBSTONES.md).
**Re-classify with Jev** is one paid call: 409 while the flag is off, 503
while another run holds the lock, 502 (audited) past a 90 s deadline.

**Entity links (#264):** Links panel, review **Links** tab, `entity.alias_*`
audit rows: [`ENTITY_ALIASES.md`](ENTITY_ALIASES.md) "Operator UI".

## Testing

### PostgreSQL integration tests

PG integration tests require `CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL` pointing at a test database.

```bash
CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL=postgresql+asyncpg://user:pass@host/testdb uv run pytest tests/ -v
```

Without it the PG test suite is **skipped** (not failed) — safe for local dev without a DB.

**In CI** (`ci.yml`'s `test` job, #287, does this), set `…_REQUIRE_PG_TESTS=1` as well to make a missing `…_TEST_DATABASE_URL` a hard failure that aborts the session:

```bash
CO_WSLCB_LICENSING_TRACKER_REQUIRE_PG_TESTS=1 CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL=postgresql+asyncpg://user:pass@host/testdb uv run pytest tests/ -v
```

With `…_REQUIRE_PG_TESTS=1`, if `…_TEST_DATABASE_URL` is missing, `pytest_sessionstart` calls `pytest.exit(returncode=1)` before any collection or test execution — catching all skip paths including `@pytest.mark.skipif` and standalone connection fixtures.

## Caching

Filter dropdowns and dashboard statistics have **no in-process cache** (#99).
Every request hits the database directly.  The underlying queries are indexed
and complete in <10 ms, so the previous TTL caches were removed to eliminate
silent inconsistency when running multiple uvicorn workers.

`invalidate_filter_cache()` and `invalidate_stats_cache()` still exist as
no-ops so admin mutation call-sites compile without changes.

Worker count has no effect on data freshness — safe to scale workers freely.

## Environment

- The checkout's virtualenv at `.venv/` (managed by `uv sync`) is for dev and the gate; each release builds its own. If the project directory moves, recreate it.
- `.venv/` keeps the dev group on purpose (#224): the test gate and pre-commit run from it, and `--no-dev` wouldn't stick anyway, because `uv run` reinstalls default groups. Audit it with `uv audit --frozen` (dev included), not `--no-dev`.
- `node_modules/` holds jsdom, for `npm test` only; `wslcb-licensing-tracker-web` never loads it. After a `package-lock.json` change, run `npm ci`, then `npm audit` (#229).
- All persistent data under `…_DATA_DIR` (Releases, above). Unset, it is `/var/lib/wslcb-licensing-tracker/data` in a release (one with a `REVISION`) and `<repo>/data` in a checkout.
- Every env var is prefixed `CO_WSLCB_LICENSING_TRACKER_` (#204), and `.env.example` is the canonical list. `…_<name>` below abbreviates it. The pre-#204 names (`DATABASE_URL`, `WSLCB_BACKUP_BUCKET`, …) are no longer read (#244): set alone, they leave the variable unset. Unset, a release's CLI and web read the database URL from `/etc/wslcb-licensing-tracker/.env` (#389); a checkout's refuse (#319), and `alembic` refuses everywhere (#297).

### `…_BUILD_ID`

A release's `REVISION` (its sha12, written by the deploy) wins; else this variable; else `"dev"` (#297). Used for static asset cache-busting (`?v=<build_id>`) and shown in the `/api/v1/health` response (`data.build`, which the deploy verifies) and the page footer.

## Day-to-day Operations

### Server lifecycle

`main` takes changes by pull request only (#282). Merging on GitHub changes nothing here, and neither does the post-merge pull: production changes when `scripts/deploy.sh` runs (Releases, above).

| Situation | Action |
|---|---|
| Code, template, CSS, `uv.lock`, unit file or migration merged | `scripts/deploy.sh`: it builds the release with its own dependencies, migrates, installs units, restarts and verifies. After a `uv.lock` change, `uv sync --dev` here too, for dev and the gate |
| Service file change (new timer added) | the deploy, then `sudo systemctl enable --now <timer-name>.timer` |
| Drop-in or host config change | By hand: After changing service files, above. The memory-pressure configs (a slice drop-in, a sysctl conf, an earlyoom default): [`MEMORY_PRESSURE.md`](MEMORY_PRESSURE.md)'s four apply commands |
| CSS change | `scripts/build-css.sh` (the pre-commit hook does this); the release ships the built file |
| DB schema change, by hand | `CO_WSLCB_LICENSING_TRACKER_DATABASE_URL=… uv run alembic upgrade head`: `alembic` refuses an unset URL (#297) |
| Test in a worktree | `CO_WSLCB_LICENSING_TRACKER_DATABASE_URL="$(sed -n 's/^CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL=//p' .env)" uv run uvicorn wslcb_licensing_tracker.app:app --host 0.0.0.0 --port 8001 --log-config src/wslcb_licensing_tracker/log_config.json`. The URL is the repo `.env`'s test one: link that file into the worktree. With no URL it refuses (#319). The tests truncate `wslcb_test`, so expect it nearly empty. Production's URL here would let its admin pages edit production with unmerged code |
| Stale process on port 8000 | `sudo systemctl restart wslcb-licensing-tracker-web.service` — never kill manually |

### Application commands

Production's CLI is the live release's: with the URL unset, it reads it from
`/etc/wslcb-licensing-tracker/.env` (#389), which root and `exedev` can read. If
it can't, it exits with one line. A checkout never reads that file (#319): `uv
run wslcb` exits with one line unless `CO_WSLCB_LICENSING_TRACKER_DATABASE_URL`
is set.

Nothing else is taken from the file, and a shell doesn't load it. The commands
below need only the database and `data/`. One that calls out (`scrape`,
`backfill-addresses`, `refresh-addresses`, `renew-addresses`,
`classify-entities`) also needs its keys, flags and contact: start its
`wslcb-licensing-tracker-task@` unit, or with flags a transient one (the
backfill under Entity classification, above).

```bash
W=/srv/wslcb-licensing-tracker/live/.venv/bin/wslcb

# Integrity
$W db check
$W db check --fix

# Data repair
$W db rebuild-links
$W db reprocess-endorsements [--code 394] [--record-id 12345] [--dry-run]
$W db reprocess-entities [--record-id 12345 ...] [--dry-run]   # --record-id repeatable (#269)
$W db seed-couple-splits [--dry-run] [--admin-email E]  # one-off: the approved #246 couple verdicts (#269); back up first (COUPLE_SPLITS.md); rerun is a no-op
$W db restore-tombstones --backup DIR [--dry-run] [--admin-email E]  # one-off: recreate non-names a pre-#261 reclassify purged (IL / IL IL from #214's backup) as tombstones (TOMBSTONES.md); rerun is a no-op
$W db reclassify-entities [--dry-run]   # regex rows + re-resolve classifications; drop regex-noise entities, unlink tombstones (#203, #206, #261)
$W db relink-entities [--dry-run]       # rebuild rule-made alias rows (format key, middle names), link keys + record-link parties; idempotent (#262, #263, #265)
$W db strip-wac-suffixes [--dry-run]    # one-off: rename/merge entities named '… PER WAC 314-…' (#211); commits only if verified
$W db ignore-jev [--model ID] [--undo] [--dry-run]  # reversible Jev rollback: entities fall back to manual/regex (#206)

# Backfill
$W ingest backfill-snapshots
$W ingest backfill-diffs [--section notifications] [--limit 100] [--dry-run]
# Replay-generated provenance extracts (#154). ~43 min for the full corpus
# (chain replay dominates). Idempotent; regenerate after a #151-style
# remediation pass or any diff_replay change that alters reconstructed state.
$W ingest generate-replay-extracts [--section notifications] [--dry-run]
$W db cleanup-redundant

# Admin users
$W admin add-user you@example.com
$W admin list-users
$W admin remove-user you@example.com

# Data stragglers: any uncompressed snapshot/diff left in data/ (the weekly
# timer's job; #200). Tooling garbage is the disk GC's: docs/DISK_GC.md.
$W ingest compress-stragglers --dry-run
$W ingest compress-stragglers
```
