# Backup and recovery (#185)

The nightly backup and the runbook around it. The pattern is the cohort's —
CannObserv/broker#4, watcher#296 D8/D9, watcher#297 — ported from watcher's
code; where this repo departs, the reason is stated. Dated drill results go in
[`RECOVERY-REHEARSALS.md`](RECOVERY-REHEARSALS.md).

## What is backed up

| | Database | `/var/lib/wslcb-licensing-tracker/data` archive |
|---|---|---|
| **What** | `pg_dump --format=custom` of `wslcb` (33.4 MB, 4.8 s on 2026-09-29) | Every file under `wslcb/licensinginfo/`, `wslcb/licensinginfo-diffs/`, `wslcb/licensinginfo-internet_archive/`, `remediation-backups/` |
| **Not** | roles (cluster state — `ops rebuild-restore` recreates `wslcb` and `wslcb_backup`) | `licensinginfo-replay/` (derived: `wslcb ingest generate-replay-extracts`), `data/*.md` |
| **Bucket** | `gs://co-gcs-wslcb-backup` | `gs://co-gcs-wslcb-archive` |
| **Key** | `daily/<host>/<stamp>.dump`; also `monthly/<host>/<stamp>.dump` on the month's first run | `<host>/<path under data/>` |
| **Retention** | lifecycle: `daily/` 30 days, `monthly/` 365 days | **none — never deleted** |
| **Verified** | `pg_restore --list` finds `alembic_version`, `license_records`, `sources`, `record_sources`; `pg_restore -f /dev/null` reads it through; sha256 in metadata | md5 vs. the bucket's `md5Hash`; a local file that differs from its object is a **failure**, never an overwrite |
| **RPO** | 24 h (scraped records since the dump replay from the archive — see *Restore*) | 24 h, plus a settle window for files still being written: 10 minutes; `remediation-backups/` a day (#273) |

`<host>` is `hostname` (`wslcb-licensing-tracker`) unless `CO_WSLCB_LICENSING_TRACKER_BACKUP_PREFIX`
says otherwise. Both phases run every night, `08:17 America/Los_Angeles` ±10 min
(after the 06:30 PT scrape has finished), as `wslcb-licensing-tracker-backup.service`
(`infra/`). Either failing fails the unit and sends an `alert` check-in.

**Why the departures.** *Monthlies* — the cohort keeps a flat 30 days, but
damage to frozen data has gone unnoticed here for weeks (#151/#152); a flat
window could leave only damaged dumps. The tier leads the key so each
lifecycle rule is a plain `matchesPrefix`. *The archive* — no cohort service
backs up files. It reuses the dump's create-only SDK path rather than restic,
whose GCS backend deletes its own lock files and whose `forget --prune` deletes
data: both need the `delete` the writer must never hold. The pages are public,
so restic's encryption buys nothing. A separate bucket, so no lifecycle edit on
the dump bucket can ever reach it. *`pg_dump --file`* rather than watcher's
stdout fd: through stdout `pg_dump` appended a second table of contents, and a
cut removing only that copy passed both verification reads (measured
2026-10-09).

**When the archive reports `differs`.** A file under `data/` no longer matches
the object it was first shipped as. These files are frozen, so one side is
damaged: the failure names both sizes, and `restore-archive --path <it>` fetches
the archived bytes to compare. If the local copy is the bad one, put the
archived bytes back. If the *archive* copy is the bad one — shipped mid-write,
typically `archive 0 B` (#273) — an administrator deletes that object, pinned
to its generation (`gcloud storage ls -l -a <object>`, then
`gcloud storage rm --if-generation-match=<gen> <object>`); the next run ships
the local file. The alert repeats nightly until the two agree; nothing is ever
shipped over the object.

**Why create-only.** The service account holds `objectCreator` + `objectViewer`
on both buckets and nothing else: no overwrite, no delete. A compromised host
cannot erase its history; retention belongs to the bucket. GCS soft-delete
(7 days, the default) stays on as a net under an administrator's mistake.

## Step 0 — what no backup holds

A rebuilt host needs these from their owners, not from GCS:

- `/etc/wslcb-licensing-tracker/.env` (names `CO_WSLCB_LICENSING_TRACKER_*`,
  `.env.example`): `…_DATABASE_URL` (with a password for `wslcb`, which
  *Restore* sets), `…_ADDRESS_VALIDATOR_API_KEY` (from CannObserv/address-validator's
  owner), `…_ENABLE_ADDRESS_VALIDATION`.
- The backup's own three files (below) — a fresh key from the GCP owner, the
  check-in key from co-status — and the check-in key's four other copies
  ([`MONITORING.md` § Key rotation](MONITORING.md#key-rotation)).
- The repo-root `.env` (GitHub PATs, `…_TEST_DATABASE_URL`) and the deploy key.
- A tailnet auth key (below).

Code is on GitHub; `infra/` holds every unit.

## Provisioning — needs the GCP project owner

The node has no `gcloud` and no identity that can create or read bucket
config. Run from a workstation with `roles/storage.admin` on `co-gcs`:

```bash
PROJECT=co-gcs
SA=co-wslcb-backup
MEMBER="serviceAccount:$SA@$PROJECT.iam.gserviceaccount.com"
LOCATION=$(gcloud storage buckets describe gs://co-gcs-blobs --format="value(location)")

for BUCKET in co-gcs-wslcb-backup co-gcs-wslcb-archive; do
    gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT" --location="$LOCATION" \
        --uniform-bucket-level-access --public-access-prevention
done

# Dumps only. The archive bucket gets NO lifecycle rule, ever.
cat > /tmp/wslcb-lifecycle.json <<'EOF'
{"rule": [
  {"action": {"type": "Delete"}, "condition": {"age": 30,  "matchesPrefix": ["daily/"]}},
  {"action": {"type": "Delete"}, "condition": {"age": 365, "matchesPrefix": ["monthly/"]}}
]}
EOF
gcloud storage buckets update gs://co-gcs-wslcb-backup --lifecycle-file=/tmp/wslcb-lifecycle.json
for BUCKET in co-gcs-wslcb-backup co-gcs-wslcb-archive; do
    gcloud storage buckets describe "gs://$BUCKET" \
        --format="yaml(name, location, lifecycle_config, soft_delete_policy, versioning_enabled)"
done
#   gcloud storage's key names; the API's camelCase spellings print nothing rather than erroring

gcloud iam service-accounts create "$SA" --project="$PROJECT" \
    --display-name="wslcb-licensing-tracker DB + data backup writer"
for BUCKET in co-gcs-wslcb-backup co-gcs-wslcb-archive; do
    for ROLE in roles/storage.objectCreator roles/storage.objectViewer; do
        gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member="$MEMBER" --role="$ROLE"
    done
done
gcloud iam service-accounts keys create co-wslcb-backup.json --iam-account="${MEMBER#serviceAccount:}"
```

The `describe` must show the two rules on the backup bucket and **none** on the
archive. Copy `co-wslcb-backup.json` to the node by `scp`, then delete the
workstation copy.

## Tailnet

The check-in goes to co-status at `http://status:9000`, reachable only over
the tailnet, as for watcher (its `docs/reference/tailscale.md` is the
reference). Policy first, from the admin console: a `tag:wslcb` whose only
grant is `tag:wslcb → tag:status:9000`, and **no** `tag:wslcb` source in any
`ssh` or `:22` rule. Then mint a key that is `tag:wslcb`-only, pre-approved and
**not ephemeral** (an ephemeral node vanishes on a clean shutdown and takes its
grants with it), and on the node:

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo install -m 644 infra/preferences.d-tailscale /etc/apt/preferences.d/tailscale
apt-cache policy tailscale | sed -n 4,6p     # each version at 600 (package pin), its pkgs.tailscale.com row at 100
read -rsp 'tailnet auth key: ' KEY; echo
sudo tailscale up --auth-key="$KEY" --hostname=wslcb --advertise-tags=tag:wslcb; unset KEY
tailscale status | head -3                    # shows tag:wslcb
curl -s http://status:9000/health             # answers, "environment": "production"
```

The pins scope the third-party apt origin to `tailscale` and its keyring; the
patching knob follows it as `origin pkgs.tailscale.com follow`, in its own
held step, because a `tailscaled` restart drops MagicDNS (and so
`status:9000`) for a few seconds (#220). Tailscale's own auto-update stays
off: apt in a window is its only path.

The unit orders `After=tailscaled.service` without `Wants=`: a tailscale
restart must not take a backup down, and a check-in that fails is itself what
the monitor alarms on.

## The co-status monitor

Created on co-status, not here (CannObserv/status#30, 2026-10-10): monitor
`co-wslcb-backup`, id `01M4KCE70FJSJKCP2WFH990CAA`, tenant `co-wslcb`, on the
same two notifier channels as `co-usa-wa-backup` and `co-observo-backup`. A
rebuilt host keeps the id and needs only the key, re-issued by co-status's
operator, terminal to terminal. Three more monitors share the tenant and its
key (scrape, classify, disk headroom): [`MONITORING.md`](MONITORING.md). The fields:

| Field | Value | Why |
|---|---|---|
| `interval_seconds` | `86400` | one run a day |
| `grace_seconds` | `7200` | the timer's 10-minute jitter plus the unit's one-hour timeout — a run killed by it cannot check in (`tests/test_infra_backup_units.py` holds them to this) |
| `renotify_seconds` | `86400` | repeat daily while missing |
| `title_template` / `body_template` | `wslcb backup {{ outcome }} on {{ source_host }}` / `{{ error }}` | rendered for an `alert` only |
| `enabled` | `true`, stated | a disabled monitor still delivers `alert`s but never alarms on silence — it looks wired and is not |

The check-in is `POST /api/v1/monitors/<id>/checkin`, `X-API-Key` (not
`Bearer` — that is a 403), body `{"status": "ok"|"alert", "variables": {…}}`.
An `alert` carries `source_host`, `outcome` (`failed`) and `error`, plus
`metadata.fault` (#194): the failed phases, `db`, `archive` or `db+archive`
(always in that order), or `setup` when the run failed before either phase (a
bucket variable unset, a misplaced key, a GCS client that can't be built). A
change of value opens a new fault and reports at once. An `ok` carries
`outcome`, `source_host`, `db_outcome`, `object`, `monthly`, `dumped_at`,
`size_bytes`, `sha256`, `alembic_head`, `db_seconds` and
`archive_{uploaded,unchanged,unsettled,failed,seconds}`. The two `seconds` are
each phase's wall time, to 0.1 s; the journal's `Backup ok` / `Backup failed`
summary carries them as `database.seconds` and `archive.seconds`, a failed
phase's too. Use the monitor's id, not its `tenant_id` — both are ULIDs, and
the wrong one is a 404.

## Install and first run

**The role first**, once per cluster (purely additive; read its header):

```bash
sudo -u postgres psql -d wslcb < scripts/setup-backup-role.sql
```

Its report must read `t` for `login`, `inherit`, `no_password`,
`reads_all_data`, `can_connect`, `f` elsewhere, and `0` for `unreadable`,
`under_row_security`, `large_objects`.

**Then a release**, which the unit runs and which holds
`google-cloud-storage`. **Then three files**, the keys `0400 root:root`, read only by
systemd; the check-in key **empty** until the monitor exists, because a missing
`LoadCredential=` source fails the start:

```bash
sudo install -m 0400 -o root -g root co-wslcb-backup.json /etc/wslcb-licensing-tracker/co-wslcb-backup.json
shred -u co-wslcb-backup.json
sudo install -m 0400 -o root -g root /dev/null /etc/wslcb-licensing-tracker/backup-checkin.key
sudo tee /etc/wslcb-licensing-tracker/backup.env >/dev/null <<'EOF'
CO_WSLCB_LICENSING_TRACKER_BACKUP_BUCKET=co-gcs-wslcb-backup
CO_WSLCB_LICENSING_TRACKER_ARCHIVE_BUCKET=co-gcs-wslcb-archive
CO_WSLCB_LICENSING_TRACKER_CONTACT_EMAIL=code@cannabis.observer
EOF
sudo chmod 0644 /etc/wslcb-licensing-tracker/backup.env
```

The contact email goes in the User-Agent that the GCS client and the check-in
send (#243). Without it they still run, sending the User-Agent without a
contact and logging an ERROR: a backup never fails over it.

**No `GOOGLE_APPLICATION_CREDENTIALS` in `backup.env`**: the unit points it at
the run's private copy (`%d/gcs`), and an env file's value would win, aiming
the job at the root-only original. The job refuses that — exit 2 and an
`alert` naming the file — rather than fail `Permission denied`, which reads as
a reason to loosen the key's mode.

```bash
sudo cp infra/wslcb-licensing-tracker-backup.service infra/wslcb-licensing-tracker-backup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start wslcb-licensing-tracker-backup.service; journalctl -u wslcb-licensing-tracker-backup -n 20 -o cat --no-pager
sudo systemctl enable --now wslcb-licensing-tracker-backup.timer          # only once the run above succeeded
```

The first run uploads the whole archive (~350 MB, ~4,900 files); a run cut
short by the one-hour timeout resumes where it stopped. Note the journal's
`Consumed … memory peak` line in the rehearsal log (#175: no swap here).
`243/CREDENTIALS` is a key file missing; `203/EXEC` an interpreter the empty
`/home` hides; `FATAL: role "wslcb_backup" does not exist` is the role script
not yet run.

**Then the check-in**, once the monitor exists — the key read at a prompt so it
reaches neither history nor argv, and through `tee` so the file keeps its mode:

```bash
read -rsp 'check-in key: ' KEY; echo
printf '%s' "$KEY" | sudo tee /etc/wslcb-licensing-tracker/backup-checkin.key >/dev/null; unset KEY
sudo tee -a /etc/wslcb-licensing-tracker/backup.env >/dev/null <<'EOF'
CO_WSLCB_LICENSING_TRACKER_BACKUP_CHECKIN_BASE_URL=http://status:9000
CO_WSLCB_LICENSING_TRACKER_BACKUP_MONITOR_ID=<monitor id>
EOF
sudo systemctl start wslcb-licensing-tracker-backup.service
```

All three or none: half a configuration logs an ERROR naming what is missing
and checks in nothing. **The key has four more copies** (scrape, classify,
the disk sensor, the drift check): restore them from this one with
[`MONITORING.md` § Key rotation](MONITORING.md#key-rotation)'s `install`
lines. Until then a missing scrape or classify copy fails that unit's start,
and an empty copy, or a missing disk-sensor or drift one, checks in nothing. A landed
check-in shows in the journal only as httpx's
`"HTTP/1.1 202 Accepted"`; the proof is the monitor's fresh last check-in.
**Then see the alarm fire** before relying on it: narrow the monitor to
`interval_seconds` 60 / `grace_seconds` 0, wait for *"has stopped reporting"*,
start the unit for *"has recovered"*, and restore 86400 / 7200.

### Prove the grant is create-only

By observation, on a probe object of its own, in **each** bucket: create it,
then try to overwrite and to delete it. Both must answer **403**. (An
`if_generation_match=0` upload over an existing name proves nothing: GCS
answers 412 whatever the grant.) As root, the one identity that can read the key:

```bash
sudo bash -c "GOOGLE_APPLICATION_CREDENTIALS=/etc/wslcb-licensing-tracker/co-wslcb-backup.json $(readlink -f /srv/wslcb-licensing-tracker/live)/.venv/bin/python -" <<'PY'
from datetime import UTC, datetime
from google.api_core.exceptions import Forbidden
from google.cloud import storage
for name in ("co-gcs-wslcb-backup", "co-gcs-wslcb-archive"):
    blob = storage.Client().bucket(name).blob(f"probe/{datetime.now(UTC):%Y%m%dT%H%M%SZ}")
    blob.upload_from_string(b"probe", if_generation_match=0)  # the create: must succeed
    for attempt, act in (("overwrite", lambda: blob.upload_from_string(b"again")),
                         ("delete", blob.delete)):
        try:
            act()
            print(f"{name} {attempt}: ALLOWED — the grant is too wide")
        except Forbidden:
            print(f"{name} {attempt}: 403 — create-only holds")
PY
```

The probes sit under `probe/`, outside every listing the tools read; being
undeletable by design, they stay (five bytes each).

## Restore

One command, for a real recovery and for a move to a new VM (#381). It
**drops** `wslcb` on this host, then:

1. creates the `wslcb` and `wslcb_backup` roles if they're missing, and gives
   `wslcb` the password in `.env`;
2. loads the dump with `pg_restore --create`, which keeps the database's owner,
   grants and settings, then analyzes;
3. brings back every archived file missing from `data/`, as that directory's owner;
4. regenerates `licensinginfo-replay/`, which no backup takes, if any of it is missing.

It can run again, over a finished restore or a failed one. The first run on an
empty host took 44 minutes: about 9 to the `files:` line, the rest step 4. The
second, with the files there, took 25 seconds (2026-12-30,
[`RECOVERY-REHEARSALS.md`](RECOVERY-REHEARSALS.md)). In a real recovery the app
can serve once the `files:` line prints: only the source viewer needs step 4.

**First:** the three files under `/etc/wslcb-licensing-tracker` (*Step 0*: `.env`,
`backup.env`, `co-wslcb-backup.json`), the data directory (README's `install -d`)
and a release. It must run as root from a release: root owns its code, and
`exedev` can write the checkout's. A rebuilt host has no `live` yet. As `exedev`,
`scripts/deploy.sh --build-only` builds a release without a database or an env
file; point `W` at that `releases/<sha12>`.

```bash
W=/srv/wslcb-licensing-tracker/live/.venv/bin/wslcb
sudo bash -c "GOOGLE_APPLICATION_CREDENTIALS=/etc/wslcb-licensing-tracker/co-wslcb-backup.json \
    $W ops restore --list --bucket co-gcs-wslcb-backup"     # choose the dump
sudo systemctl stop 'wslcb-licensing-tracker-*.timer' wslcb-licensing-tracker-web.service
sudo $W ops rebuild-restore --object daily/wslcb-licensing-tracker/<stamp>.dump
sudo $W ops rebuild-check --prefix wslcb-licensing-tracker  # exit 0: sound
```

**The dump is always named,** never the latest: once a rebuilt host's own timer
has run, its newest dump is a real, verifiable dump of the wrong database.
`--list` shows every host's dumps, with `SUSPECT` beside a name later than the
bucket's own creation time for it (a skewed clock or a forgery). A move names
the dump in `REBUILD_OBJECTS`, which `sudo` drops unless told otherwise:
`sudo --preserve-env=REBUILD_OBJECTS`. With neither, the command refuses.

**It refuses, with nothing dropped,** when:

- a unit that uses the database is running, or a timer that starts one. The
  health check's counts: it restarts a stopped web app within 5 minutes;
- anything else is connected to the database, or another restore is running;
- the data directory is missing or root's: the files get its owner;
- `.env` names any host but `localhost`. During a move, this host's own name is
  still the old VM;
- the dump is of another database, or fails its sha256 or the read-through.

**If it fails after that,** the database may be partly loaded (`--create` can't
be one transaction). Fix the cause and run it again. After a killed run,
`pg_restore` goes on for some seconds and holds its connection, so the next run
refuses until it ends; the killed run's dump stays in `/tmp/wslcb-rebuild-*`,
root's alone, to be deleted. A file that is already there with other bytes is
reported, never replaced: see *When the archive reports `differs`* above.

**`rebuild-check`** tests what stays true once the host has written more: both
roles and their attributes, `wslcb`'s login with the password in `.env`, the
database's owner, grants and settings, the schema against the release's, that
the main tables aren't empty, that every file `--prefix`'s host shipped is there
byte for byte, and that every `sources` row has its file. The expected owner,
grants and settings are `EXPECTED_*` in `rebuild.py`, written down from
production: change them with the database. If the only complaint is a schema
older than the release's, deploy, which migrates it, and check again.

**Then recover what came after the dump.** As `exedev`, `$W ingest
backfill-snapshots` and `$W ingest backfill-diffs` re-ingest every page the
archive holds that the dump doesn't — idempotent, duplicates are skipped — so
scraped records are lost only back to the archive's last run. Address
validations since the dump are lost; `backfill-addresses` re-runs them at the
usual quota cost. Then deploy, which migrates a schema behind the release, and
start the web app, then the timers.

**To look at a dump without touching `wslcb`:** `ops restore --object KEY
--download-only DIR`, or `--into` an empty scratch database (`--help`).
`ops restore-archive --prefix HOST --into DIR [--path SUBTREE]` does the same
for files. Both take the key and buckets from the environment (`.env.example`).

### The last sync before a move

The nightly archive leaves out files changed in the last 10 minutes, and
`remediation-backups/` files changed in the last day. Once every writer has
stopped, and **before** the last backup:

```bash
sudo $W ops rebuild-sync
```

It ships them all, then compares every file with the bucket's md5, and exits
non-zero if one is left behind. It refuses while a task unit, or a timer that
starts one, is active; the backup's timer may stay on. **Never run it on a host
that is still writing:** the archive never overwrites, so a file shipped
half-written stays that way. It lists the files that are in no backup, which are
the loose ones at the top of `data/`.

## Drill

Quarterly, and after any change to `backup.py`, `restore.py`, `rebuild.py` or
the unit. The real command, into a scratch cluster on its own port with a data
directory of its own, never the installed ones: roles belong to a whole cluster,
so a scratch database beside `wslcb` won't do. Outside the quiet ranges
(`.skills/patching-hosts`), with small memory settings, as there's no swap. The
first run takes about 1.2 GB of memory at its peak, and 2 GB of disk:

```bash
sudo pg_createcluster 16 drill --port 5433 --start-conf=manual -o shared_buffers=32MB \
    -o maintenance_work_mem=32MB -o max_connections=20 -o max_wal_size=256MB
sudo pg_ctlcluster 16 drill start
sudo install -d -o exedev -g exedev /var/tmp/wslcb-drill
SCRATCH="--port 5433 --data-dir /var/tmp/wslcb-drill"
for run in 1 2; do     # the second over the first, as at a cutover
    sudo $W ops rebuild-restore --object daily/wslcb-licensing-tracker/<stamp>.dump $SCRATCH
    sudo $W ops rebuild-check --prefix wslcb-licensing-tracker $SCRATCH
done
```

Then two checks `rebuild-check` leaves out, as they hold only until the next write:

1. Row counts match the dump's own: `pg_restore --data-only -f - <dump> | awk
   '/^COPY /{t=$2;n=0;next} /^\\\.$/{print t, n; next} {n++}'` against
   `SELECT count(*)` per table.
2. `db check` against the scratch cluster gives production's own result:

```bash
sudo bash -c 'CO_WSLCB_LICENSING_TRACKER_DATABASE_URL="$(sed -n "s|^CO_WSLCB_LICENSING_TRACKER_DATABASE_URL=\(.*\)localhost/wslcb$|\1localhost:5433/wslcb|p" /etc/wslcb-licensing-tracker/.env)" \
    /srv/wslcb-licensing-tracker/live/.venv/bin/wslcb db check'
sudo pg_dropcluster --stop 16 drill; sudo rm -r /var/tmp/wslcb-drill
```

Record the date, object, timings and anything that surprised you in
`RECOVERY-REHEARSALS.md`. Every test run also rehearses both a plain round trip
(`tests/test_backup_restore_rehearsal.py`; needs `…_TEST_DATABASE_URL`) and
these commands, against throwaway clusters (`tests/test_rebuild_cluster.py`).
