# WSLCB Licensing Tracker

A web application that scrapes, archives, and provides searchable access to licensing activity published by the **Washington State Liquor and Cannabis Board (WSLCB)**.

The Board publishes a [rolling 30-day report](https://licensinginfo.lcb.wa.gov/EntireStateWeb.asp) of new license applications, approvals, and discontinuances for alcohol, cannabis, tobacco, and vapor product businesses across Washington State. This tracker scrapes that report twice daily and preserves the data in a searchable database, building a historical archive that extends beyond the 30-day window.

A project of [Cannabis Observer](https://cannabis.observer/) 🌱🏛️🔍

**Live instance:** [https://wslcb-licensing-tracker.exe.xyz:8000/](https://wslcb-licensing-tracker.exe.xyz:8000/)

## Features

- **Twice-daily automated scraping** of the WSLCB statewide licensing activity page
- **Full-text search** across business names, locations, applicants, license types, and license numbers
- **Normalized endorsements** — numeric license codes from approved/discontinued records are resolved to human-readable names via a managed code→endorsement mapping
- **Address standardization** — raw business addresses are parsed into structured components (street, suite, city, state, ZIP) via an external validation API, fixing ~6% of records with mis-parsed cities
- **Filterable results** by record type, application type, endorsement, state, city, and date range
- **Record detail pages** with related records for the same license number
- **CSV export** of any search result set, for admins; a setting opens it to everyone (off by default)
- **Historical archive** — the source only shows 30 days, but the database retains all data
- **License transfer tracking** — ASSUMPTION records capture both seller and buyer business names and applicants
- **Location change tracking** — CHANGE OF LOCATION records capture both previous and new business addresses
- **Entity normalization** — applicant names (people and organizations) are extracted into a shared `entities` table with name cleaning (uppercasing, stray punctuation removal), enabling cross-license analysis (e.g., "show all licenses for person X")
- **Deduplication** — safe to re-scrape; duplicate records are automatically skipped
- **Content hash detection** — scrapes are skipped entirely when the page hasn't changed (common on weekends), avoiding redundant parsing, snapshot files, and provenance noise

## Data

The tracker captures three categories of licensing activity:

| Section | Description |
|---|---|
| **New Applications** | Businesses that have submitted new license applications, renewals, changes of location, tradename changes, corporate officer changes, and other application types |
| **Approved** | Licenses recently approved by the Board |
| **Discontinued** | Licenses that have been discontinued |

Each record includes:

| Field | Description |
|---|---|
| Date | Notification, approval, or discontinuance date |
| Business Name | Registered business name (for ASSUMPTION records, the buyer's business name) |
| Business Location | Full street address including city, state, and ZIP (raw and standardized components) |
| Applicant(s) | Named applicants (new applications only; for ASSUMPTION records, the buyer's applicants) |
| Previous Business Name | Seller's business name (ASSUMPTION records only) |
| Previous Applicant(s) | Seller's applicants (ASSUMPTION records only) |
| Previous Location | Origin address before relocation (CHANGE OF LOCATION records only, new applications section) |
| Endorsements | One or more license/endorsement types (e.g., "CANNABIS RETAILER", "GROCERY STORE - BEER/WINE"), normalized from text names or numeric WSLCB codes |
| Application Type | RENEWAL, NEW APPLICATION, CHANGE OF LOCATION, ASSUMPTION, DISCONTINUED, etc. |
| License Number | WSLCB license number |
| Contact Phone | Business contact phone number |

## Architecture

| Component | Technology |
|---|---|
| Scraper | Python, [httpx](https://www.python-httpx.org/), [BeautifulSoup4](https://www.crummy.com/software/BeautifulSoup/) + lxml |
| Address validation | External API ([address-validator](https://address-validator.exe.xyz:8000/docs)) for USPS-standardized parsing |
| Database | [PostgreSQL](https://www.postgresql.org/) with [tsvector](https://www.postgresql.org/docs/current/datatype-textsearch.html) + [pg_trgm](https://www.postgresql.org/docs/current/pgtrgm.html) full-text search |
| Web framework | [FastAPI](https://fastapi.tiangolo.com/) with [Jinja2](https://jinja.palletsprojects.com/) templates |
| Frontend | Server-rendered HTML, [HTMX](https://htmx.org/), [Tailwind CSS](https://tailwindcss.com/) (pre-built CLI, custom brand palette) |
| Scheduling | systemd timers (scraper twice-daily, address validation daily) |

## Logging

All modules use Python’s `logging` module via a centralized configuration in `log_config.py`. Output format is auto-detected:

- **Interactive terminal (TTY):** human-readable with timestamps — `2026-02-23 04:18:47  INFO      scraper  Starting scrape of ...`
- **systemd / pipe (non-TTY):** JSON lines via [python-json-logger](https://github.com/madzak/python-json-logger) — `{"timestamp": "2026-02-23T04:18:47", "level": "INFO", "name": "scraper", "message": "Starting scrape of ..."}`

Uvicorn’s access and error logs are routed through the same formatter for consistent output.

## Project Structure

```
wslcb-licensing-tracker/
├── app.py                  # FastAPI web application
├── api_routes.py           # Versioned API router (/api/v1/*)
├── admin_routes.py         # Admin router (/admin/*: dashboard, users, audit log)
├── admin_endorsement_routes.py # Admin endorsement-curation router (/admin/endorsements*)
├── admin_entity_routes.py  # Admin entity review router: classification (#208), links (#264) (/admin/entities/*)
├── admin_auth.py           # Admin authentication (exe.dev proxy headers)
├── cli.py                  # Unified CLI entry point (click groups: ingest, db, admin)
├── display.py              # Presentation formatting (format_outcome, summarize_provenance, classification_badge)
├── parser.py               # Pure HTML/diff parsing (no DB, no side effects)
├── diff_replay.py          # Chain replay of CO diff archives (#151; no DB, no side effects)
├── text_utils.py           # Pure-string text normalization (clean_entity_name, strip_duplicate_marker, strip_wac_annotation, …)
├── engine.py               # Async SQLAlchemy engine factory (…_DATABASE_URL env var; unset, a release reads /etc's .env, #389)
├── models.py               # SQLAlchemy Core Table definitions (all 20 tables)
├── schema.py               # Alembic-based schema init (alembic upgrade head)
├── db.py                   # Async location/source/provenance helpers + shared constants
├── pipeline.py             # Async ingestion pipeline (insert_record, ingest_batch)
├── enrichment.py           # Enrichment step names, per-step versions, stamp_enrichment (#267)
├── scraper.py              # Async scraper (WSLCB page fetch, archive, ingest)
├── relay.py                # Import operator-relayed captures during an IP block (#201)
├── backfill_snapshots.py   # Async backfill from archived HTML snapshots
├── backfill_diffs.py       # Async backfill from CO diff archives
├── replay_extracts.py      # Replay-generated provenance extracts (#154)
├── integrity.py            # Async integrity checks (run_all_checks, fix_orphaned_locations)
├── endorsements.py         # Async endorsement pipeline
├── endorsements_seed.py    # Async endorsement seeding and repair
├── endorsements_admin.py   # Async admin helpers for endorsement management
├── entities.py             # Async entity normalization + regex classifier
├── entity_aliases.py      # Entity alias layer: format key, middle-name rule, canonical election, eff() resolution, relink, manual links (#262, #265)
├── entity_classification.py # Classification resolver (manual > Jev > regex), manual rows, Jev rollback (#206)
├── entity_wac_repair.py    # One-off rename/merge of WAC-suffixed entities: `db strip-wac-suffixes` (#211)
├── jev_client.py           # HTTP transport for TypeSafe Jev classification (#207)
├── jev_classifier.py       # Jev orchestration: candidates, batches, run rows, check-in payload (#207)
├── classification_review.py # Audited operator actions, review queue, health/spend queries (#208)
├── alias_review.py         # Audited link/unlink/dismiss actions + entity-page Links panel data (#264)
├── alias_suggestions.py    # Review-queue Links tab: comma-drop, legal-designator, single-token, middle-name-conflict suggestions (#264, #265)
├── entity_splits.py       # Couple names (#269): prefill (shape, cut-off completion, fuller form), verdict reads
├── split_review.py        # Couple verdicts: audited split / keep / clear, split panel, Couples tab queue (#269)
├── couple_seed.py         # One-off: the operator-approved #246 couple verdicts (wslcb db seed-couple-splits, #269)
├── tombstone_restore.py   # One-off: recreate purged non-names as tombstones from a backup (wslcb db restore-tombstones, #261)
├── address_client.py       # HTTP transport for the address-validator service
├── address_validator.py    # Async address validation DB layer
├── link_records.py         # Async application→outcome record linking
├── queries_hydrate.py      # Integration layer: enrich_record, hydrate_records
├── queries_search.py       # Core search + single-record lookups (imports db only)
├── queries_filter.py       # Filter dropdowns (no cache — always live from DB)
├── queries_stats.py        # Dashboard statistics (no cache — always live from DB)
├── queries_export.py       # Flat CSV export (streaming + batch)
├── queries_entity.py       # Entity-centric record queries
├── admin_audit.py          # Async admin audit log
├── substances.py           # Async regulated substance CRUD
├── data_migration.py       # Run-once data migration framework (resolves #85)
├── disk_hygiene.py         # Data-straggler compression (#138); tooling tiers retired to the disk GC (#200)
├── backup.py               # Nightly pg_dump + data/ archive mirror to GCS, create-only (#185); libpq passwords by env (#194)
├── checkin.py              # co-status dead-man check-ins: backup (#185), scrape (#196), classify (#207)
├── restore.py              # Fetch/verify/restore a dump; fetch archive files (#185)
├── rebuild.py              # One-command restore, final sync and check, for a recovery or a move to a new VM (#381)
├── log_config.py           # Centralized logging configuration
├── config.py               # Runtime config helpers (get_build_id); env vars in .env.example
├── seed_code_map.json      # Seed data: WSLCB numeric code → endorsement name(s)
├── .env                    # Dev env vars, prefixed per .env.example (gitignored)
├── templates/
│   ├── base.html           # Base layout template
│   ├── index.html          # Dashboard with stats
│   ├── search.html         # Search interface with filters
│   ├── detail.html         # Record detail page
│   ├── 404.html            # Not-found error page
│   ├── entities.html       # Entities landing page (searchable, paginated)
│   ├── entity.html         # Entity detail page
│   ├── admin/
│   │   ├── base.html       # Admin base layout
│   │   ├── dashboard.html  # System dashboard
│   │   ├── endorsements.html # Endorsement management (list, suggestions, codes)
│   │   ├── entity_review.html # Entity review queue: classification (#208), Links tab (#264), Couples tab (#269)
│   │   ├── users.html      # Admin user management
│   │   └── audit_log.html  # Audit log
│   └── partials/
│       ├── flash_banner.html      # Admin flash banner macro (#330)
│       ├── results.html           # Search results partial (HTMX)
│       ├── record_table.html      # Shared record table (results + entity pages)
│       ├── entities_results.html  # Entities results partial (HTMX)
│       ├── entities_filters.html  # Entities filter-card macros; swapped out of band on live search (#215)
│       ├── classification_badge.html # Entity type chip + public provenance badge macros (#209)
│       ├── entity_admin_panel.html # Entity-page classification panel, admins only (#208)
│       ├── entity_classification_forms.html # Classification action form macros (#208)
│       ├── entity_links_panel.html # Entity-page Links panel, admins only (#264)
│       ├── link_suggestions.html  # Review queue's Links tab list (#264)
│       ├── entity_split_panel.html # Couple split panel: entity page + Couples tab (#269)
│       └── source_viewer.html     # Source viewer partial (HTMX iframe)
├── static/                 # Static assets
│   ├── css/
│   │   ├── input.css       # Tailwind source (@tailwind directives, badge classes)
│   │   └── tailwind.css    # Pre-built Tailwind output (committed)
│   ├── js/
│   │   ├── search.js       # Search page: section toggle, state→city fetch, endorsement dropdown
│   │   ├── admin-endorsements.js  # Admin endorsements page
│   │   ├── flash.js        # Admin banners: read out on load, kept until dismissed (#330)
│   │   ├── htmx-status.js  # Every page: result count announced, focus kept after paging (#372), failed htmx requests shown (#330)
│   │   └── detail.js       # Record detail page: source viewer toggle
│   └── images/             # Cannabis Observer brand assets (icon + wordmark SVGs)
├── data/                   # Persistent data (gitignored)
│   └── wslcb/                  # Archived data by source
│       ├── licensinginfo/      # HTML snapshots from licensinginfo.lcb.wa.gov
│       │   └── [yyyy]/         # Archived HTML snapshots by year
│       └── licensinginfo-diffs/  # CO diff archive files
│           ├── notifications/  # Unified diffs of the notifications section
│           ├── approvals/      # Unified diffs of the approvals section
│           └── discontinued/   # Unified diffs of the discontinued section
├── package.json            # JS test tooling only (devDependencies: jsdom)
├── pyproject.toml          # Python project metadata, dependencies, ruff + pytest + coverage config (uv)
├── scripts/
│   ├── build-css.sh            # Rebuild Tailwind output (run manually or via pre-commit)
│   ├── ci_service.sh           # Starts CI's Postgres from the first registry that serves it: the skill's copy, never edited (#324)
│   ├── deploy.sh               # Release deploy: deploying-releases' core, never edited (#297; see docs/DEPLOYMENT.md)
│   ├── deploy_hooks.sh         # This repo's configuration for it
│   ├── deploy_drift.py         # Hourly drift check, installed with the core, never edited (see docs/DRIFT.md)
│   ├── download-tailwind.sh    # Download platform-specific Tailwind CLI binary
│   ├── pre-commit-tailwind.sh  # Pre-commit hook wrapper for build-css.sh
│   ├── pre-ship.sh             # Ship-gate wrapper: parses .env, execs the vendored shipping-work gate (#240)
│   ├── setup-backup-role.sql   # Once per cluster: the backup's read-only `wslcb_backup` role (#185)
│   ├── verify-memory-pressure.sh # Checks the memory-pressure stack is in force on this host (#175; see docs/MEMORY_PRESSURE.md)
│   └── relay/                  # Operator's Mac: relay-capture.sh + LaunchAgent plist (#201)
├── alembic.ini             # Alembic config (repo root, not inside alembic/)
├── alembic/                # Alembic schema migrations
│   ├── env.py
│   ├── script.py.mako
│   └── versions/
│       ├── 0001_baseline_postgresql_schema.py
│       ├── 0002_fts.py
│       ├── 0003_timestamp_columns.py
│       ├── 0004_nullable_std_address_line_2.py
│       ├── 0005_address_validation_attempted_at.py
│       ├── 0006_co_replay_source_type.py
│       ├── 0007_replay_extract_role.py
│       └── 0008_relayed_scrape.py
├── infra/                  # systemd unit and timer files (copy to /etc/systemd/system/)
│   ├── wslcb-licensing-tracker-web.service           # Web app service
│   ├── wslcb-licensing-tracker-task@.service         # Oneshot task template
│   ├── wslcb-licensing-tracker-scraper.timer         # Twice-daily scraper timer
│   ├── wslcb-licensing-tracker-task@scrape.service.d/ # Scrape check-in drop-in: key credential, 2 h timeout (#196; key file first)
│   ├── wslcb-licensing-tracker-task@import-relayed.service.d/ # Relay import: 30 min timeout, no check-in (#201)
│   ├── wslcb-licensing-tracker-entity-classification.timer # Weekly Jev classification, the classify dead-man (#207)
│   ├── wslcb-licensing-tracker-task@classify-entities.service.d/ # Classify check-in drop-in: key credential, 1 h timeout (#207; key file first)
│   ├── wslcb-licensing-tracker-healthcheck.service   # Health check service (restarts web on failure)
│   ├── wslcb-licensing-tracker-healthcheck.timer     # Health check timer (every 5 minutes)
│   ├── wslcb-licensing-tracker-address-validation.timer # Daily address renewal timer, renew-addresses (#195)
│   ├── wslcb-licensing-tracker-task@renew-addresses.service.d/ # Daily renewal: 90 min timeout (#195)
│   ├── wslcb-licensing-tracker-backup.service        # Nightly DB + data/ backup to GCS (#185; see docs/RECOVERY.md)
│   ├── wslcb-licensing-tracker-backup.timer          # Daily at 08:17 Pacific, after the morning scrape
│   ├── wslcb-licensing-tracker-drift.service         # Drift check: is live behind main, or the host off the release? (#297)
│   ├── wslcb-licensing-tracker-drift.timer           # Hourly; enabled by hand (docs/DRIFT.md)
│   └── sudoers.d-wslcb-healthcheck # sudoers snippet for passwordless restart
├── skills/                 # Claude Code agent skills (symlinks to skills-vendor/)
├── skills-vendor/          # Vendored skill repos (git submodules)
│   ├── gregoryfoster-skills/   # gregoryfoster/skills submodule
│   └── obra-superpowers/       # obra/superpowers submodule
├── tests/                  # Test suite
│   ├── conftest.py              # Shared fixtures (sample record dicts)
│   ├── _support.py              # Directly-imported helpers (engine stamping for bare TestClient)
│   ├── _skip_pin.py             # `--expect-skips FILE`: CI fails a run whose skipped tests drift from the pin (#287)
│   ├── cli_helpers.py           # Shared helpers for the CLI test modules
│   ├── htmx_fixtures.py         # Renders the htmx harness's pages from the templates (#232)
│   ├── test_htmx_fixtures.py    # Checked-in harness fixtures match a fresh render (#232)
│   ├── test_parser.py           # Parser function tests
│   ├── test_diff_replay.py      # Chain replay of unified-diff archives (#151)
│   ├── test_text_utils.py       # Pure-string normalization tests
│   ├── test_display.py          # Presentation formatting tests
│   ├── test_models.py           # SQLAlchemy Table definition tests
│   ├── test_app.py              # App lifespan and startup tests; every template autoescaped under Starlette 1.x (#221)
│   ├── test_config.py           # Runtime config helper tests (get_build_id, Jev threshold, User-Agent #243)
│   ├── test_address_client.py   # Address client's shared pool + User-Agent (#243)
│   ├── test_cli_user_agent.py   # `wslcb ops user-agent` (#243)
│   ├── test_log_config.py       # Structured-logging regression tests (#162)
│   ├── test_routes.py           # Public route tests
│   ├── test_api_routes.py       # Versioned API route tests
│   ├── test_source_viewer.py    # Source viewer route tests
│   ├── test_admin_auth.py       # Admin authentication tests
│   ├── test_admin_routes.py     # Admin route tests
│   ├── test_admin_entity_routes.py # Admin classification review route tests
│   ├── test_admin_users.py      # Admin user management route tests
│   ├── test_admin_auth_pg.py    # Admin user CLI DB logic (require the test DB)
│   ├── test_admin_users_pg.py   # Admin user route DB logic (require the test DB)
│   ├── test_admin_endorsements.py # Admin endorsement/substance route tests
│   ├── test_data_migration.py   # Run-once data migration framework tests
│   ├── test_engine.py      # Async engine factory tests; unset URL: a release reads /etc's .env (#389), a checkout refuses (#319)
│   ├── test_db.py            # Location/source/provenance helper tests
│   ├── test_schema.py        # Alembic migration tests (require the test DB)
│   ├── test_pipeline.py      # Ingestion pipeline tests (require the test DB)
│   ├── test_enrichment.py    # Ingest and reprocess stamp one version per step (#267)
│   ├── test_queries.py       # Search, filter, stats tests (require the test DB)
│   ├── test_link_records.py  # Record linking tests (require the test DB)
│   ├── test_endorsements.py  # Endorsement pipeline tests (require the test DB)
│   ├── test_endorsements_seed.py # Endorsement seeding tests (require the test DB)
│   ├── test_endorsements_admin.py # Admin endorsement helper tests
│   ├── test_entities.py      # Entity normalization tests (require the test DB)
│   ├── test_entity_aliases.py # Alias layer: link_key, election, resolution, relink, write API, hooks (PG parts require the test DB)
│   ├── test_entity_splits.py # Couple names: prefill on the 14 fixtures, member rows, guards, display (PG parts require the test DB)
│   ├── test_split_review.py  # Couple verdicts: audited writes, validation, split panel, Couples queue (require the test DB)
│   ├── test_couple_seed.py   # The #246 seeded pass: dry run, apply, rerun, refusals (require the test DB)
│   ├── test_tombstone_restore.py # Restoring #214's purged non-names: restore, rerun, refusals, then a full reprocess (require the test DB)
│   ├── test_entity_classification.py # Classification resolver + Jev rollback (require the test DB)
│   ├── test_entity_wac_repair.py # WAC-suffix rename/merge + verification (require the test DB)
│   ├── test_classification_review.py # Operator actions, review queue, health (require the test DB)
│   ├── test_alias_review.py   # Audited alias actions + Links panel data (require the test DB)
│   ├── test_alias_suggestions.py # Links-tab suggestion generators (PG parts require the test DB)
│   ├── test_integrity.py     # Integrity check tests (require the test DB)
│   ├── test_scraper.py       # Scraper hash dedup + check-in outcome/history/variables (#196), freshness (#197)
│   ├── test_backfill_snapshots.py # Two-phase snapshot ingest and repair helpers
│   ├── test_backfill_diffs.py   # Diff-archive scanning, dry-run, and live ingest
│   ├── test_replay_extracts.py  # Replay-generated provenance extracts (#154)
│   ├── test_address_validator.py # Address validation DB layer tests
│   ├── test_admin_audit.py   # Admin audit log tests
│   ├── test_substances.py    # Regulated substance CRUD tests
│   ├── test_cli.py              # Click CLI group and subcommand tests
│   ├── test_cli_scrape.py       # Scrape CLI: post-scrape backfill, co-status check-in (#196)
│   ├── test_relay.py            # Relay import: names, validation, inbox drain (#201)
│   ├── test_cli_relay.py        # `wslcb ingest import-relayed` exit codes, no check-in (#201)
│   ├── test_relay_laptop.py     # relay-capture.sh (stubbed curl/scp/ssh), plist, drop-in (#201)
│   ├── test_cache_removal.py    # Cache removal verification tests (#99)
│   ├── test_disk_hygiene.py     # Straggler compression; the tooling tiers stay retired (#200)
│   ├── test_backup.py           # Dump verify/tiers + archive mirror rules, against GCS fakes (#185); fault, timings, DSN split (#194)
│   ├── test_checkin.py          # Dead-man check-in config + retry rules, per monitor (#185, #196); 4xx hints + body (#199)
│   ├── test_restore.py          # --latest across tiers, suspect names, verified fetch (#185)
│   ├── test_rebuild.py          # rebuild-restore's guard, object and files, rebuild-sync, the check's file half, against fakes (#381)
│   ├── test_rebuild_cluster.py  # Restore twice and check on real throwaway clusters: owner, grants, settings, refusals (#381)
│   ├── test_cli_rebuild.py      # `wslcb ops rebuild-restore|rebuild-sync|rebuild-check` (#381)
│   ├── pg_cluster.py            # Throwaway PostgreSQL clusters for tests of roles and databases (#381)
│   ├── test_cli_backup.py       # `wslcb ops backup|restore|restore-archive` (#185)
│   ├── test_backup_restore_rehearsal.py  # Real pg_dump → fake bucket → pg_restore round trip (#185)
│   ├── child_pytest.py          # Runs pytest in a child process with a clean environment (#357)
│   ├── scratch_db.py            # Rehearsal + a11y scratch DBs: pid-namespaced name, drop past autovacuum, leak sweep (#202)
│   ├── test_scratch_db.py       # scratch_db drop fallback/retry/leak warning; real stray-session drop + sweep (#202)
│   ├── test_infra_backup_units.py  # wslcb-licensing-tracker-backup unit sandbox + timer pins (#185)
│   ├── test_infra_scrape_unit.py   # scrape check-in drop-in + monitor timing pins (#196)
│   ├── test_infra_classify_unit.py # classify timer + check-in drop-in + monitor window pins (#207)
│   ├── test_infra_address_validation_unit.py # daily renew-addresses timer + timeout drop-in pins (#195)
│   ├── test_infra_compress_stragglers_unit.py # weekly straggler timer in the old disk-hygiene slot; the tooling timer stays retired (#200)
│   ├── test_jev_client.py       # Jev transport: request shape, retries, malformed answers (#207)
│   ├── test_jev_classifier.py   # Classify-once runs, lock, failures, check-in payload (require the test DB)
│   ├── gcs_fakes.py             # SDK-faithful google-cloud-storage fakes (#185)
│   ├── test_seed_code_map.py    # Structural guards for seed_code_map.json
│   ├── test_doc_sensitive_paths.py # Guards .skills/doc-sensitive-paths + doc-sections against inert entries (#172, #173)
│   ├── test_no_channel_urls.py  # No live Mayfly channel URL in any tracked file (#181)
│   ├── test_docs_layout.py      # Dated docs stay in docs/specs/ + docs/plans/, not docs/superpowers/ (#176)
│   ├── test_skill_listing.py    # .claude/settings.json skillOverrides: keys name real skills; delegated + kept skills stay listed/callable (#268)
│   ├── test_docs_production_cli.py # AGENTS.md + docs/ commands run the live release's CLI, never the checkout's (#297); a checkout command sets the database URL (#319)
│   ├── test_docs_checkin_keys.py # MONITORING.md § Key rotation names every co-wslcb check-in key copy, mode, recipe + check (#241)
│   ├── test_infra_memory_pressure.py # infra/ memory-pressure configs, SocratiCode pin agreement + loopback recreate (#175, #180, #222)
│   ├── test_infra_web_unit.py    # wslcb-licensing-tracker-web starts after Postgres, never bound to its lifetime (#184)
│   ├── test_journald_config.py # journald drop-in: persistent, 512M; on the host, the flush unmasked + journal on disk (#186)
│   ├── test_log_target_config.py # PID 1 LogTarget drop-in: provisioner#62's bytes, sorts after exeuntu's (#254)
│   ├── test_needrestart_config.py # needrestart drop-in lists restarts, never performs them (#184)
│   ├── test_patching_hosts_knob.py # .skills/patching-hosts reads clean under the vendored reader; review dates never gate; backup line names what the unit dumps and the vendored backup_covers accepts it; Tailscale, NodeSource and GitHub CLI origins/pins, NodeSource's and GitHub CLI's source lines and keys; a quiet range covers every timer firing, and each is a restarter or excepted as none (#192, #193, #220, #223, #237, #238, #239, #292)
│   ├── test_pre_ship_wrapper.py # scripts/pre-ship.sh: linked worktree loads the primary's .env, exports names only, warns when none, skips non-identifier keys, exit 2 without the delegate, never loads /etc's (#235, #240)
│   ├── test_attest_local_gate_knob.py # .skills/attest-local-gate is a tracked `on` the vendored reader accepts; .skills/worktree_venv stays untracked and ignored, or every attesting push.sh refuses (#260)
│   ├── test_merge_mode_knob.py  # .skills/merge_mode is a tracked `pr` the vendored merge-mode.sh accepts; context-cadence.yml is the pr render, and only its start-checks job holds actions: write (#282, #307)
│   ├── test_certifi_bundle.py   # certifi ≥ 2026.10.19 in lock + venv, no emSign ECC Root CA - G3 (#220)
│   ├── test_dependency_floors.py # starlette, python-multipart, anyio, idna, lxml, soupsieve, mako (#221), pyasn1 (#250), opentelemetry-api (#256) + dev: virtualenv, filelock (#280), pytest, pygments (#224, #229) ≥ advisory fix in lock + venv; npm: ws, form-data (#229) in package-lock.json
│   ├── test_pytest_basetemp.py  # pytest keeps one basetemp, only for a failed run (#200)
│   ├── test_warning_ratchet.py  # pyproject filterwarnings fail a run on a new RuntimeWarning / PytestWarning / own DeprecationWarning; one narrow starlette ignore, live only while httpx2 is absent (#216)
│   ├── deploy/                  # The deploy core's harness, contract, unit and hook tests, and the drift check's (#297)
│   │   └── test_drift_runtime_paths.py # Templates, static files and migrations count as code that runs, though no unit names them
│   ├── a11y/                    # Accessibility tiers (#306, docs/ACCESSIBILITY.md); a11y_html.py, axe_check.py + test_a11y_*.py are the skill's, never edited
│   │   ├── pages.py                 # Which pages the render and browser tiers sweep, from the app's routes
│   │   ├── seed.py                  # Fills their scratch database through the app's own functions
│   │   ├── conftest.py              # Their live server, floors and tags
│   │   ├── test_pages.py            # The page list finds every router
│   │   ├── test_rules.py            # Markup rules no copied tier holds: header scope, focus rings, skip link, aria-current, reduced motion, hover contrast
│   │   ├── test_opened_states.py    # Browser: dialog, filter, banners and paging by keyboard, 320 px, error + signed-out pages (#330)
│   │   ├── test_tier_switch.py      # That tier fails, not skips, when asked for and unable to run (#357)
│   │   └── vendor/                  # axe-core, SHA-pinned
│   ├── ci/                      # Guards for .github/workflows/ci.yml (#287), browser.yml (#360) and orca.yml (#361)
│   │   ├── test_gate_workflow.py    # `gate` runs the pre-commit definition alone; every workflow held or named as an exception (#360); locked uv, timeouts, least permissions, no Docker Hub image (ci_service.sh's included), ci_service.sh unedited, job names = deploy_hooks.sh's CI_JOBS (cohort asset; #300, #324)
│   │   ├── test_ci_attestation.py   # `test` skips only for an attested branch push or human same-repo PR (evaluated `if:`s)
│   │   ├── test_ci_test_job.py      # Triggers, host versions, the step that starts Postgres, full suite + skip pin, JS harness, SHA pins
│   │   ├── test_browser_workflow.py # browser.yml: the UI paths that start it, no push or daily run, no skips (#360)
│   │   ├── test_orca_workflow.py    # orca.yml: on demand only, three listening jobs and one verdict, pins, no secret (#361)
│   │   ├── test_tailwind_hook.py    # Under CI the Tailwind hook leaves its rebuild unstaged, so stale CSS fails
│   │   ├── test_runner_skips.py     # The skip pin's behaviour, the pin file's form, every browser test pinned (#357)
│   │   ├── no_skips.txt             # The `browser` job's empty skip pin (#306)
│   │   └── runner_skips.txt         # Tests the runner skips (host-only), measured on a runner
│   ├── orca/                    # The on-demand Orca run (#361, docs/ACCESSIBILITY.md); nothing here is in the suite or on the host
│   │   ├── checks.mjs               # Each check: page, keys, words expected
│   │   ├── listen.mjs               # Drives Orca and Firefox through them once
│   │   ├── judge.mjs, report.mjs    # Was it spoken; the runs combined into the summary
│   │   ├── serve.py                 # Holds the browser tier's seeded server up meanwhile
│   │   └── fetch-orca.sh, package*.json # The pinned Orca bundle, guidepup and Playwright
│   ├── js/
│   │   ├── test_detail.js       # Source viewer toggle JS tests (Node + jsdom)
│   │   ├── htmx_harness.js      # Serves rendered fixtures + static/ to jsdom running the vendored htmx (#232)
│   │   ├── test_accessibility.js # License Type disclosure, result status, failed htmx requests (#330), focus after paging (#372)
│   │   ├── test_orca.js         # The Orca run's judging and report, without Orca (#361)
│   │   ├── test_htmx.js         # htmx behaviour: /entities OOB live search (#215), Back shows the URL's state (#231)
│   │   └── fixtures/            # Pages rendered by tests/htmx_fixtures.py (regenerate, never hand-edit)
│   └── fixtures/                # Minimal HTML fixtures for parser tests
└── docs/                   # Operations and architecture documentation
    ├── ACCESSIBILITY.md     # WCAG target, a11y guards + rules (#306)
    ├── ADDRESS_VALIDATION.md # address-validator client: key + flags, renewal TTL + pacing (#195), address commands
    ├── COUPLE_SPLITS.md     # Couple verdicts: split/keep/trust, member links, seed (#269)
    ├── DEPLOYMENT.md        # systemd setup, service lifecycle, ops reference
    ├── DISK_GC.md           # Provisioner's disk GC + headroom sensor on this host: config, what stays repo-side (#200)
    ├── ENTITY_ALIASES.md    # Entity alias layer: tables, resolution, format-key and middle-name rules, relink triggers (#262, #265)
    ├── TOMBSTONES.md        # Operator-confirmed non-names kept unlinked: effects, clearing, restore-tombstones (#261)
    ├── LOGGING.md           # uvicorn log routing: --log-config, shared JSON formatter, ColorMessageFilter; persistent journal, PID 1 log target
    ├── MEMORY_PRESSURE.md   # No swap + co-hosted prod: earlyoom, memory configs, SocratiCode pins (#175)
    ├── MIGRATIONS.md        # Alembic chain, revision history, adding a migration
    ├── MONITORING.md        # co-status dead-man check-ins: backup + scrape monitors, scrape drop-in install (#196)
    ├── PATCHING.md          # patching-hosts run: knob, needrestart list mode, NodeSource Node.js, GitHub CLI (#192, #239, #292)
    ├── RELAY.md             # Relayed scrape during the WSLCB block: VM + Mac install, monitoring (#201)
    ├── RECOVERY.md          # Nightly GCS backup, restore, a move's last sync (#185, #381)
    ├── RECOVERY-REHEARSALS.md # The quarterly drill, and a dated log of what each proved (#185)
    ├── SCHEMA.md            # Table/column reference; entity tables in SCHEMA-ENTITIES.md
    ├── SCHEMA-ENTITIES.md   # Entity-table columns and rules, split from SCHEMA.md (#271)
    ├── SKILLS.md            # AI agent skill inventory and trigger phrases
    ├── SOCRATICODE.md       # Code-exploration tool table, per-tool notes, graph health, index scope
    ├── SOURCE_PAGE.md       # WSLCB source page structure and field label quirks
    ├── STYLE.md             # Brand colors and CSS conventions
    ├── plans/               # Dated implementation plans (archive)
    ├── research/            # Dated analyses and audits (archive)
    └── specs/               # Dated design specs (archive)
```

## Setup

### Prerequisites

- Python 3.12+
- PostgreSQL 14+
- systemd (for scheduling; optional if running manually)

### Installation

```bash
git clone --recurse-submodules https://github.com/CannObserv/wslcb-licensing-tracker.git
cd wslcb-licensing-tracker

# Install dependencies (requires uv — https://docs.astral.sh/uv/)
uv sync --dev

# Install pre-commit hooks (ruff lint/format + Tailwind CSS rebuild)
uv run pre-commit install

# JS test dependencies (jsdom, for `npm test`; not used in production)
npm ci
```

### Configure the database

The CLI, the web app and `alembic` read the PostgreSQL URL from the environment,
and refuse to run without it: a checkout has no default database, and none of
them loads a `.env` file. Set it in the shell that runs the commands below, then
apply the schema:

```bash
export CO_WSLCB_LICENSING_TRACKER_DATABASE_URL=postgresql+asyncpg://user:password@localhost/wslcb
export CO_WSLCB_LICENSING_TRACKER_CONTACT_EMAIL=you@example.com   # the scrape identifies itself by it
uv run alembic upgrade head
```

A repo-root `.env` (gitignored; start from `.env.example`) is for the tooling: the
ship gate takes the test database's URL from it, and a deploy its `GH_TOKEN`.

### Run the initial scrape

```bash
uv run wslcb ingest scrape
```

This fetches the current 30-day report, inserts records into the PostgreSQL database, and archives a copy of the source HTML under `data/wslcb/licensinginfo/`.

### Start the web application

```bash
uv run uvicorn wslcb_licensing_tracker.app:app --host 0.0.0.0 --port 8000 --log-config src/wslcb_licensing_tracker/log_config.json
```

`--log-config` routes uvicorn's own access/error lines through the app's JSON formatter so journald never mixes plain-text and JSON records (GH #162).

Then visit [http://localhost:8000](http://localhost:8000).

### Set up automated scraping (systemd)

The units run read-only releases under `/srv/wslcb-licensing-tracker`, which
`scripts/deploy.sh` builds from `origin/main` and switches, never a checkout
([`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md#releases)). On a new host, once,
with `/etc/wslcb-licensing-tracker/.env` and `backup.env` (the deploy reads
both; [`docs/RECOVERY.md`](docs/RECOVERY.md)) each setting
`CO_WSLCB_LICENSING_TRACKER_DATA_DIR=/var/lib/wslcb-licensing-tracker/data`:

```bash
sudo install -d -o root -g root -m 0755 /srv/wslcb-licensing-tracker /var/lib/wslcb-licensing-tracker
sudo install -d -o exedev -g exedev -m 0755 /var/lib/wslcb-licensing-tracker/data
export GH_TOKEN="$(grep -m1 '^GH_TOKEN=' .env | cut -d= -f2-)"   # the deploy asks GitHub about CI with it (#308)
scripts/deploy.sh --no-restart   # the first release: build, migrate, link live, install the units
sudo cp -r infra/wslcb-licensing-tracker-task@renew-addresses.service.d /etc/systemd/system/
sudo install -m 0444 infra/sudoers.d-wslcb-healthcheck /etc/sudoers.d/wslcb-healthcheck

sudo systemctl daemon-reload
sudo systemctl enable --now wslcb-licensing-tracker-web.service
sudo systemctl enable --now wslcb-licensing-tracker-scraper.timer
sudo systemctl enable --now wslcb-licensing-tracker-address-validation.timer
sudo systemctl enable --now wslcb-licensing-tracker-healthcheck.timer
scripts/deploy.sh --verify "$(cat /srv/wslcb-licensing-tracker/live/REVISION)"   # restart and prove the first release
```

The healthcheck service polls `/api/v1/health` every 5 minutes and automatically restarts the web app if it is unreachable. The `sudoers.d-wslcb-healthcheck` snippet grants the necessary permission for a passwordless `systemctl restart wslcb-licensing-tracker-web.service`.

The scraper runs twice daily at 12:30 AM and 6:30 AM Pacific with up to 5 minutes of random delay.

Each run can check in to a co-status dead-man monitor, so a failing or stopped scraper alerts (#196). Its drop-in, `infra/wslcb-licensing-tracker-task@scrape.service.d/`, is deliberately not in the copy block above: it needs its key file first, or every scrape fails to start. Install it from [`docs/MONITORING.md`](docs/MONITORING.md).

Check the timer status:

```bash
systemctl list-timers wslcb-licensing-tracker-scraper.timer
journalctl -u wslcb-licensing-tracker-task@scrape.service   # scraper logs
journalctl -u wslcb-licensing-tracker-web.service       # web app logs
```

### Commands on the production host

The sections below write `wslcb` for the CLI. In a dev checkout that is `uv run wslcb`, with `CO_WSLCB_LICENSING_TRACKER_DATABASE_URL` set; on the production host it is the live release's, `/srv/wslcb-licensing-tracker/live/.venv/bin/wslcb`. There, a command that calls an outside service runs as its unit, which has the keys: `sudo systemctl start wslcb-licensing-tracker-task@backfill-addresses.service` ([`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md#application-commands)).

### Configuration

| Environment Variable | Default | Description |
|---|---|---|
| `CO_WSLCB_LICENSING_TRACKER_ADDRESS_VALIDATOR_API_KEY` | *(none)* | API key for the address validation service. Every variable carries this prefix; `.env.example` lists them all (#204). |

Archived HTML snapshots and other persistent data are stored under `CO_WSLCB_LICENSING_TRACKER_DATA_DIR`: unset, `./data/` relative to the project root, or `/var/lib/wslcb-licensing-tracker/data` in a deploy release.

## API Endpoints

### Public UI Routes

| Endpoint | Description |
|---|---|
| `GET /` | Dashboard with summary statistics |
| `GET /search` | Search interface (HTML) or HTMX partial results |
| `GET /record/{id}` | Record detail page |
| `GET /entities` | Searchable, paginated entity list (`?q=`, `?type=`, `?subtype=`, `?sort=`); each row shows its subtype and provenance badge. Alias variants are listed under their party: counts are distinct records over the party, and `q` also matches a variant's spelling (#263) |
| `GET /entity/{id}` | Entity detail page — type, subtype, provenance badge and all license records for a person or organization, across its alias spellings ("Also listed as"). A global alias variant 302-redirects to its party with `?from=` (#263); a signed-in admin stays with `?stay=1` (#264) |
| `GET /source/{source_id}/record/{record_id}` | HTMX partial — renders archived source HTML for a specific record |

### Versioned API (`/api/v1/`)

| Endpoint | Description |
|---|---|
| `GET /api/v1/cities` | JSON list of cities for a given state (query param `state`) |
| `GET /api/v1/stats` | JSON aggregate statistics |
| `GET /api/v1/export` | Streaming CSV export (same query params as `/search`). Admins only: 404 to anyone else unless `CO_WSLCB_LICENSING_TRACKER_ENABLE_PUBLIC_CSV_EXPORT` is on (#377) |
| `GET /api/v1/health` | Liveness — 200 OK or 503 when the DB is unavailable; `data.scrape` reports scrape freshness but never fails it (#197) |
| `GET /api/v1/health/ingest` | Data freshness — 503 when the last successful scrape is over 26 h old or there has never been one, for external uptime checks |

All `/api/v1/` responses use a consistent JSON envelope: `{"ok": bool, "message": "...", "data": ...}`. The CSV export endpoint is exempt: it returns raw CSV, or the site's HTML 404 page to a caller who may not export.

### Admin Routes (`/admin/`)

| Endpoint | Description |
|---|---|
| `GET /admin/` | System dashboard — record counts, recent scrapes, data quality checklist, entity classification health/spend |
| `GET /admin/endorsements` | Endorsement management — list, duplicate suggestions, code mappings |
| `GET /admin/entities/review` | Entity review queue (`?tab=unknown` for *Subtype unknown*, `?tab=links` for link suggestions, #264) |
| `POST /admin/entities/{id}/{classify,accept,not-a-name,clear-manual,flag,jev}` | Audited classification actions; each 303-redirects to its `next` path. `jev` is a paid call (409 while disabled) |
| `POST /admin/entities/{id}/{alias,not-linked}` | Audited *Same as…* (manual link) and *Not linked to…* (dismissal); form `target` (id or name), `scope` `licence`/`everywhere`, `licence`, `note` (#264) |
| `POST /admin/entities/aliases/{alias_id}/unlink` · `POST /admin/entities/dismissals/{id}/undo` | Audited unlink (a manual row is deleted; a rule row gets a dismissal) and undo of a dismissal (#264) |
| `GET /admin/entities/lookup?target=` | `<option>` list of names for the link forms' target field (HTMX) |
| `GET /admin/users` | Admin user management — add/remove admins |
| `GET /admin/audit-log` | Audit log — paginated history of all admin mutations |

Admin routes are protected by exe.dev proxy authentication (`X-ExeDev-Email` / `X-ExeDev-UserID` headers). The first admin user must be bootstrapped via CLI:

```bash
wslcb admin add-user you@example.com
```

## License Type Normalization

The WSLCB source page uses two different representations for license types:

- **New applications** list endorsements as semicolon-separated text (e.g., `GROCERY STORE - BEER/WINE; SNACK BAR`)
- **Approved/discontinued** records use opaque numeric codes (e.g., `450,`)

Historical data also uses a hybrid `"CODE, NAME"` format (e.g., `"450, GROCERY STORE - BEER/WINE"`). The tracker normalizes all three into a shared `license_endorsements` table, linked to records via a `record_endorsements` junction table. A seed mapping of 103 known codes is loaded at startup from `seed_code_map.json`, and new mappings are automatically discovered by cross-referencing license numbers that appear in both sections.

## Address Standardization

Business addresses are stored in a normalized `locations` table — each unique raw address string from the WSLCB source is stored once and shared across all license records that reference it. Records link to locations via `location_id` and `previous_location_id` foreign keys.

Each location is standardized via an external address validation API into structured USPS-standard components:

| Field | Example |
|---|---|
| `address_line_1` | `1200 WESTLAKE AVE N` |
| `address_line_2` | `STE 100` |
| `std_city` | `SEATTLE` |
| `std_state` | `WA` |
| `std_zip` | `98109-3528` |

Locations are validated at scrape time. When a new record references an already-known address, it reuses the existing location row and skips the API call. Un-validated locations can be backfilled:

```bash
wslcb ingest backfill-addresses
```

The daily timer runs `renew-addresses`, which also renews early from due-date peaks within the rolling 24h budget (#195; see [`docs/ADDRESS_VALIDATION.md`](docs/ADDRESS_VALIDATION.md#renewal-ttl--pacing)).

To re-validate all locations (e.g., after the validation service is updated):

```bash
wslcb ingest refresh-addresses
```

address-validator allows USPS 140 calls per rolling 24h (a $25/month budget, #245), so a full refresh runs past it within minutes, gets Google answers instead, and leaves the scrape hooks no budget for a day. To work through a list of locations at a sustainable pace, pass `--location-ids FILE --budget-reserve 40` and run it daily (see [ADDRESS_VALIDATION.md](docs/ADDRESS_VALIDATION.md)).

This is safe to interrupt — progress is committed in batches and each location's timestamp is updated individually.

## Integrity Checks

To check the database for data quality issues:

```bash
wslcb db check
```

This reports orphaned locations, broken foreign keys, un-enriched records, endorsement anomalies, and entity duplicates.

To auto-fix safe issues (e.g., remove orphaned locations):

```bash
wslcb db check --fix
```

The original raw address string is always preserved in `locations.raw_address`. If the validation service is unavailable, the scrape completes normally and standardized fields remain empty until a future backfill.

## ASSUMPTION Records

ASSUMPTION records represent one business assuming (purchasing) a license from another. They contain data about both the seller and buyer, using different field labels than standard records:

| Source Field | DB Column | Description |
|---|---|---|
| Current Business Name | `previous_business_name` | Seller's business name |
| Current Applicant(s) | `previous_applicants` | Seller's applicants (often empty) |
| New Business Name | `business_name` | Buyer's business name |
| New Applicant(s) | `applicants` | Buyer's applicants |
| Business Location | `location_id` → `locations` | Single shared location |
| Contact Phone | `contact_phone` | Buyer's contact phone |

## CHANGE OF LOCATION Records

CHANGE OF LOCATION records represent a business moving to a new physical address. In the new applications section, they use different field labels to capture both the origin and destination:

| Source Field | DB Column | Description |
|---|---|---|
| Current Business Location | `previous_location_id` → `locations` | Origin address (moving from) |
| New Business Location | `location_id` → `locations` | Destination address (moving to) |

Both the previous and new addresses are stored as entries in the `locations` table, each with their own regex-parsed and USPS-standardized components.

In the approved section, CHANGE OF LOCATION records only have `location_id` (the new address) — the source page does not provide the previous address for approved records.

## Entity Normalization

Applicant names (people and organizations behind each license) are extracted from the semicolon-delimited `applicants` and `previous_applicants` fields into a shared `entities` table. This enables cross-license analysis — e.g., viewing all licenses associated with a particular person.

Names are normalized at ingestion time:

- **Uppercased** for consistency (the WSLCB source is predominantly uppercase but occasionally uses mixed case)
- **Stray trailing punctuation stripped** — the source occasionally appends errant periods or commas to names (e.g., `WOLDU ARAYA BERAKI.`). These are removed while preserving legitimate suffixes like `INC.`, `JR.`, `SR.`, `LTD.`, `CORP.`, etc.
- **Deduplicated** by exact name match — the same person appearing on multiple licenses shares a single entity row

The first element of the `applicants` string (the business name) is excluded from entity extraction — only the individual people and organizations are stored.

Each entity is classified `person` or `organization`, with an `entity_subtype` for organizations (business, nonprofit, trust, estate, tribe, government, unknown) and a `classification_source` (regex, Jev or manual). Every source's answer is kept in `entity_classifications`; the shown values are resolved from them (#206, see [`docs/SCHEMA-ENTITIES.md`](docs/SCHEMA-ENTITIES.md)). Public pages show the subtype and a vendor-neutral badge: **Rules**, **AI · NN%** or **Reviewed** (#209).

The same cleaning is applied to the `applicants` and `previous_applicants` string columns on `license_records`, so FTS search results and CSV exports are consistent with entity names.

Entities are classified as `person` or `organization` by a heuristic that checks for business-indicator patterns (`LLC`, `INC`, `CORP`, `TRUST`, etc.).

## Source Provenance

Every license record is linked to the source artifact(s) it was extracted from via a many-to-many `record_sources` junction table. This tracks *where* each record came from (live scrape, archived snapshot, Internet Archive, etc.), when the source was captured, and what role the source played (first introduction, corroboration, or data repair).

### Source Types

| ID | Slug | Description |
|---|---|---|
| 1 | `live_scrape` | Direct scrape of the WSLCB licensing page |
| 2 | `co_archive` | Cannabis Observer archived HTML snapshots |
| 3 | `internet_archive` | Wayback Machine snapshots |
| 4 | `co_diff_archive` | Cannabis Observer diff-detected change snapshots |
| 5 | `manual` | Manually entered or corrected records |
| 6 | `co_replay` | Reconstructed from CO diff chain replay (#154) |
| 7 | `relayed_scrape` | WSLCB page captured off-host by the operator during an IP block (#201) |

### Roles

| Role | Meaning |
|---|---|
| `first_seen` | This source introduced the record to the database |
| `confirmed` | Record already existed; this source corroborates it |
| `repaired` | This source was used to fix/enrich the record |

Provenance is displayed on record detail pages as collapsed summary badges (e.g., "⚡ Live Scrape ×13, 📁 CO Archive ×10") with an expandable list of individual sources.

## Backfilling from Snapshots

To ingest historical records and repair broken data from archived HTML snapshots:

```bash
wslcb ingest backfill-snapshots
```

This runs a two-phase process:
1. **Ingest** — insert new records from all archived snapshots (duplicates are safely skipped)
2. **Repair** — fix broken ASSUMPTION records (empty business names) and CHANGE OF LOCATION records (missing locations)

Safe to re-run at any time. Address validation is deferred; run `wslcb ingest backfill-addresses` afterward to validate new locations.

## Backups

Nightly, `wslcb-licensing-tracker-backup.timer` dumps the database and mirrors the frozen source
files under `data/` to two GCS buckets, create-only, with a co-status dead-man
check-in (#185). Install and restore:
[`docs/RECOVERY.md`](docs/RECOVERY.md); drills: [`docs/RECOVERY-REHEARSALS.md`](docs/RECOVERY-REHEARSALS.md).

```bash
wslcb ops restore --list                                   # dumps, both tiers
wslcb ops restore --latest --prefix HOST --download-only DIR
wslcb ops restore-archive --prefix HOST --into DIR [--path SUBPATH]
sudo wslcb ops rebuild-restore --object KEY                # DROPS the database, then roles + database + files (#381)
sudo wslcb ops rebuild-check --prefix HOST                 # exit 0 when a restored host is sound
sudo wslcb ops rebuild-sync                                # before a move's last backup: ship what the nightly holds back
```

## Testing

The project uses pytest with async PostgreSQL mocks and static HTML fixtures. Tests that require a live database are skipped unless `CO_WSLCB_LICENSING_TRACKER_TEST_DATABASE_URL` is set. Non-PG tests run in under 2 seconds with no network calls.

```bash
uv run pytest tests/ -v              # coverage runs automatically
uv run pytest tests/ -v --no-cov    # skip coverage for quick iteration
npm test                             # JS tests (Node + jsdom), incl. the htmx harness
```

The htmx harness (`tests/js/test_htmx.js`, #232) runs the vendored htmx under jsdom (there's no browser on the host) against pages rendered from the real templates. Those pages are checked in under `tests/js/fixtures/`. After a template change, regenerate them with `uv run python -m tests.htmx_fixtures`; `tests/test_htmx_fixtures.py` fails until you do.

**CI** (`.github/workflows/ci.yml`, #287) runs on PRs and pushes to `main`, a manual run and a daily schedule. `gate` runs `pre-commit run --all-files`. Under CI the Tailwind hook leaves its rebuild unstaged, so stale `static/css/tailwind.css` fails. `test` runs the whole suite against Postgres 16, then `npm run test:js`. `scripts/ci_service.sh` starts that Postgres, from `mirror.gcr.io` or, when it refuses the pull, ECR Public (#324). The script is a copy of the vendored skill's: a hand edit fails the suite, but an outdated copy only warns, so after a skills bump read pytest's warnings summary and run the `cp` it names. `test` skips for a commit whose `gate/local` attestation says the local gate already ran it. On a runner the host-only tests skip, and `pytest --expect-skips tests/ci/runner_skips.txt` fails the run if that set changes.

**The browser checks** (`.github/workflows/browser.yml`, #306, #360) run axe over every page in headless Chromium, then the interaction tests. They run only on a PR that changes the UI, or on demand: [when to run them by hand](docs/ACCESSIBILITY.md#when-the-browser-checks-run).

**The Orca run** (`.github/workflows/orca.yml`, #361) reports what a screen reader says on the seeded pages. It runs only on demand, from a push to an `orca/**` branch or *Run workflow*: [when, how, and what a result means](docs/ACCESSIBILITY.md#orca-on-demand).

The project follows **red/green TDD**: every new feature and bug fix starts with a failing test, then the minimum code to make it pass, then refactoring.

Test structure:

| File | Scope |
|---|---|
| `tests/test_parser.py` | Pure HTML parsing functions — all record types, edge cases |
| `tests/test_text_utils.py` | Pure-string normalization — clean_entity_name, strip_duplicate_marker, strip_wac_annotation, clean_applicants_string |
| `tests/test_display.py` | Presentation formatting — outcome statuses, provenance summaries |
| `tests/test_models.py` | SQLAlchemy Table definition smoke tests |
| `tests/test_app.py` | App lifespan and startup |
| `tests/test_routes.py` | Public route tests — dashboard layout, search, stat cards, entities list + live-search filter links (#215) |
| `tests/test_api_routes.py` | Versioned API routes — cities, stats, export, health checks + scrape freshness |
| `tests/test_source_viewer.py` | Source viewer route — snapshot dispatch, iframe rendering, not-found cases |
| `tests/test_admin_auth.py` | Admin authentication — header extraction, env-var fallback, redirect/403 |
| `tests/test_admin_routes.py` | Admin route rendering and redirects |
| `tests/test_admin_entity_routes.py` | Classification review routes — queue page, actions, safe `next`, error codes, Jev re-classify |
| `tests/test_admin_users.py` | Admin user management routes — add, remove, list, self-removal guard |
| `tests/test_admin_endorsements.py` | Admin endorsement/substance routes — add, remove, set-endorsements |
| `tests/test_data_migration.py` | Run-once migration framework — idempotency, ordering |
| `tests/test_engine.py` | Async engine factory |
| `tests/test_db.py` | Location/source/provenance helper functions |
| `tests/test_schema.py` | Alembic migration tests (require the test DB) |
| `tests/test_pipeline.py` | Ingestion pipeline — insert, dedup, endorsements, entities (require the test DB) |
| `tests/test_enrichment.py` | Enrichment versions — ingest and reprocess stamp the same per-step version; retired steps refused (#267) |
| `tests/test_queries.py` | Search, filters, stats, export, entity queries (require the test DB) |
| `tests/test_link_records.py` | Record linking — bulk, incremental, outcome status (require the test DB) |
| `tests/test_endorsements.py` | Endorsement pipeline — processing, repair, alias system (require the test DB) |
| `tests/test_endorsements_seed.py` | Endorsement seeding and code-map repair (require the test DB) |
| `tests/test_endorsements_admin.py` | Admin endorsement helpers — similarity, suggestions, dismissals |
| `tests/test_entities.py` | Entity normalization — extraction, dedup, reprocessing, reclassify through the resolver (require the test DB) |
| `tests/test_entity_aliases.py` | Alias layer (#262, #265): `link_key`, canonical election, middle-name rule, `eff()` resolution, cycle checks, `relink` idempotence, manual links + dismissals, ingest/type-change/merge/purge/reprocess hooks, spec worked cases (PG parts require the test DB) |
| `tests/test_entity_splits.py` | Couple names (#269): prefill on the 14 #246 fixtures, member rows at ingest and reprocess, guards (protection, type, merge, alias rules), chips / listed-as / banner / `/entities` (PG parts require the test DB) |
| `tests/test_split_review.py` | Couple verdicts (#269): audited split / keep / clear, validation, the split panel, the Couples queue (require the test DB) |
| `tests/test_couple_seed.py` | The #246 seeded pass (#269): dry run, apply, rerun, refusals, admin attribution (require the test DB) |
| `tests/test_tombstone_restore.py` | `restore-tombstones` (#261): backup parsing, original ids/dates/authors, audit, rerun, refusals, dry run, a full reprocess afterwards (require the test DB) |
| `tests/test_entity_classification.py` | Classification resolver, manual rows, protected/confirmed-noise sets, `ignore-jev` (require the test DB) |
| `tests/test_entity_wac_repair.py` | `strip-wac-suffixes` — rename, twin/group merge, regex refresh, link renumbering, noise skip, dry-run, idempotence, mismatch report (require the test DB) |
| `tests/test_classification_review.py` | Audited operator actions, review-queue membership/order, entity detail, health/spend (require the test DB) |
| `tests/test_jev_client.py` | Jev transport — request shape, 429/529 retry, auth errors, malformed responses fail the batch |
| `tests/test_jev_classifier.py` | Jev runs — classify once, modes, advisory lock, failure stops, run rows, check-in payload (require the test DB) |
| `tests/test_integrity.py` | Integrity checks — all check and fix functions, stamps behind the current version (require the test DB) |
| `tests/test_scraper.py` | Scraper — content hash deduplication, redundant data cleanup, run history + freshness |
| `tests/test_address_validator.py` | Address validation DB layer — standardize, validate, backfill; renewal TTLs, early renewal and a walked rolling 24h budget (#195) |
| `tests/test_admin_audit.py` | Admin audit log — log_action, get_audit_log, filters, pagination |
| `tests/test_substances.py` | Regulated substance CRUD — get, add, remove, set-endorsements |
| `tests/test_htmx_fixtures.py` | htmx harness fixtures are byte-identical to a fresh render of the templates (#232) |
| `tests/js/test_htmx.js` | Vendored htmx under jsdom: `/entities` OOB live search (#215); Back shows the URL's query in every control, never a cached snapshot (#231) |
| `tests/conftest.py` | Shared fixtures: sample record dicts, pg_conn/pg_engine (skipped without the test DB URL) |
| `tests/fixtures/` | Minimal HTML files exercising each record type and section |

## Data Source

All data is sourced from the Washington State Liquor and Cannabis Board's public licensing activity page:

**[https://licensinginfo.lcb.wa.gov/EntireStateWeb.asp](https://licensinginfo.lcb.wa.gov/EntireStateWeb.asp)**

> *STATEWIDE New License Applications, Approvals, and Discontinuances (for past 30 days, in order of most recent date)*

This is an unofficial tracker and is not affiliated with or endorsed by the WSLCB.

## License

MIT
