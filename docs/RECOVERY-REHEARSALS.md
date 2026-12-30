# Recovery rehearsals

Dated record of backup drills and what each proved. The procedure is
[`RECOVERY.md`](RECOVERY.md) → *Drill*. Newest first.

## Every test run

`tests/test_backup_restore_rehearsal.py`, against `CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL`:

- **Round trip** — a real `pg_dump` of the migrated test database passes the
  backup's own verification, ships to a fake bucket, comes back by
  `--latest` with its sha256 and `pg_restore` checks, and restores into an
  empty scratch database with the same schema version and the same row counts
  in `alembic_version`, `license_records`, `sources`, `record_sources`,
  `scrape_log`.
- **Truncated dump refused** — a real archive cut at 60 % fails verification.
- **Failed restore leaves the target untouched** — a mid-restore collision rolls
  back the whole `--single-transaction` load.

`tests/test_rebuild_cluster.py`, on throwaway clusters of its own (#381):

- **`rebuild-restore` twice in a row** — a real dump into a cluster without the
  roles, then again over the result: owner, grants and settings as they were.
- **`rebuild-check` fails** without the `wslcb_backup` grant, the owner, a
  setting, a role's attribute, the password, a table's rows or a shipped file.
- **Refusals** — the installed database in use, another session on the target, a
  dump of another database.

The round trip's scratch target is `tests/scratch_db.py`'s (#202). An autovacuum worker on
it makes the test role's `DROP … WITH (FORCE)` fail `42501`, so teardown falls
back to a plain `DROP`. A drop that still loses warns `ScratchDatabaseLeaked`
with the holders' `pg_stat_activity` rows, and the next run's setup sweeps it.

## Log

| Date | By | Object | What it proved | Notes |
|---|---|---|---|---|
| 2026-12-30 | agent | `daily/…/20261230T162337Z.dump` | **Quarterly drill, and the first of `ops rebuild-restore`** (#381), into a scratch Postgres 16 cluster on port 5433 with its own data directory. Run 1 from empty, 43 min 40 s: 5,076 files downloaded by about 9 min, then 78,651 replay extracts regenerated (~34 min). Run 2 over it, 25 s, nothing downloaded or regenerated. `rebuild-check` exit 0 after each, in 5 s. Equal to production: owner, grants, settings, roles, table ACLs, indexes. All 28 tables' row counts equal the dump's own `COPY` counts (`license_records` 133,126; `record_sources` 2,896,105; `sources` 88,008). `db check` reports production's own result (7 placeholder endorsements). Diff archive and `remediation-backups/` identical to live `data/`; every extract too, once unpacked. Refused as designed: no object, another session, a missing grant (the check). Killed mid-load, then run again: sound. | memory low 4.6 GB available, from 5.8. `rebuild-sync` was only seen to refuse here, as the writers' timers run. `pg_trgm` comes back owned by `postgres`, not `wslcb`: a dump doesn't record it. Cluster and files removed afterwards |
| 2026-10-10 | agent + status-agent | `daily/…/20261010T171126Z.dump`, `…T171352Z.dump` | **Alarm rehearsal** (status#30, co-status DB times): first check-in `pending`→`ok` 17:11:36.608Z; PATCH 60/0 → "has stopped reporting" 17:12:53.744Z (dispatch `01M4KCV9AAHBKCNRY33BKQV6QA`, succeeded; seen in Mailgun and Slack); PATCH back 86400/7200 17:13:14Z, *before* the recovery run; `missing`→`ok` "has recovered" 17:14:49.820Z (dispatch `01M4KCYTKBGWPXT4TK0C96R0AS`, succeeded). co-status's pending key shredded 17:15:06Z. | recovery run took 59 s against 11 s at 17:11Z, all of it between dump start and "Backup ok"; cause not attributed |
| 2026-10-09 | timer | `daily/…/20261009T152111Z.dump` | **First scheduled run** (15:21:11Z → 15:21:22Z, 11 s): steady state — new daily, no second monthly, archive 4,861 `unchanged`. #184's one-off `wslcb-20260929T155657Z.dump` + `globals-…sql` shredded after it. | still no check-in |
| 2026-10-09 | agent | `daily/…/20261009T145806Z.dump` | **First drill.** `restore --latest --prefix wslcb-licensing-tracker --into wslcb_drill --run-as postgres` in 13.9 s. Go/no-go: alembic head `0007` = metadata; all 21 tables' row counts equal the dump's own `COPY` counts (`license_records` 122,736 = production; `record_sources` 2,458,154; `sources` 87,897); `wslcb db check` reports exactly production's result (5 placeholder endorsements, pre-existing). `restore-archive --path remediation-backups`: 28 files, `diff -r`-identical to live `data/`. | scratch DB dropped afterwards |
| 2026-10-09 | agent | first run | **First real run** (hand-started 14:58:05Z, done 15:12:14Z, ~14 min): dump 33,900,288 bytes to `daily/` and — first of the month — `monthly/`; archive 4,861 uploaded, 0 failed. Create-only probe before it: create ok, overwrite and delete **403** in both buckets. | unit memory ~141 MB peak observed mid-run; journal kept no `Consumed` line (volatile journal, #186). No check-in yet: monitor pending on CannObserv/status |
| 2026-10-09 | agent | (test DB) | `pg_dump` through stdout appends a second TOC (123,728 vs 62,474 bytes on the test DB); a 60 %–99 % cut of it passes `--list` *and* `-f /dev/null`, yet restores identically — the cut took only the trailing copy. With `--file` every cut 30 %–99 % fails. The job writes with `--file`. | pre-install; no bucket yet |
