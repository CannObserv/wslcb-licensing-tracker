# Migration Framework

Schema is managed by **Alembic** against PostgreSQL. Revisions live in
`alembic/versions/`; `alembic.ini` is at the **repo root**, not inside
`alembic/`.

- `alembic_version` (one row) tracks the applied head. Alembic skips revisions
  already recorded there, so `upgrade head` is idempotent.
- `schema.init_db()` runs `command.upgrade(cfg, "head")` programmatically on an
  existing connection. It is safe to call on every startup. There is no
  `create_all` anywhere — the migration chain is the only path that creates
  schema.
- Fresh databases replay the chain from `0001`, which is a full baseline: it
  creates every table, index, and seed row in one revision.

| Revision | Adds |
|---|---|
| `0001_baseline_postgresql_schema` | Full initial PostgreSQL schema — all tables, indexes, seed data. Subsumes the 15 migrations of the retired SQLite `PRAGMA user_version` framework, so their individual numbering no longer exists anywhere in the tree. |
| `0002_fts` | `pg_trgm` extension, `search_vector` column, FTS trigger |
| `0003_timestamp_columns` | Timestamp columns `TEXT` → `TIMESTAMPTZ` |
| `0004_nullable_std_address_line_2` | Makes `locations.std_address_line_2` nullable |
| `0005_address_validation_attempted_at` | `locations.address_validation_attempted_at`, backfilled from `address_validated_at` (#150) |
| `0006_co_replay_source_type` | Seeds the `co_replay` source type (#154) |
| `0007_replay_extract_role` | Allows the `replay_extract` `record_sources` role (#154) |
| `0008_relayed_scrape` | Seeds the `relayed_scrape` source type; `scrape_log.origin` + `scrape_log.captured_at` (#201) |
| `0009_entity_classification` | `entities.entity_subtype` + `entities.classification_source`; `entity_classifications`, `entity_review_flags`, `classification_runs` (#206) |
| `0010_entity_subtype_matches_type` | CHECKs tying `entity_subtype` to `entity_type` on `entities` and `entity_classifications`: set iff `organization` (#212) |
| `0011_entity_aliases` | `entity_aliases`, `entity_alias_dismissals`, `entities.link_key` (NULL until `wslcb db relink-entities` fills it) (#262) |
| `0012_record_entities_party` | `record_entities.party_id` (derived alias party; trigger defaults it to `entity_id`), index `(party_id, record_id)` (#263) |
| `0013_entity_splits` | `entity_splits`, `entity_split_members`, `record_entities.via_entity_id` (member rows of a split couple) (#269) |

Each revision's `down_revision` points at the previous number, so the chain is
strictly linear — no branches or merge points.

**To add a migration:** change `models.py`, then
`uv run alembic revision --autogenerate -m "<description>"`, review the
generated file (autogenerate misses server defaults, CHECK constraints, and
data backfills), and verify with `uv run alembic upgrade head` against an empty
database. Do **not** hand-edit `0001` to carry new columns — that was the
SQLite-era pattern and it breaks every database already past the baseline.
Set `CO_WSLCB_LICENSING_TRACKER_DATABASE_URL` for that verify run: unset, `alembic/env.py` refuses
(#297; until then it fell back to prod's `wslcb`). Production migrates in the
deploy's `migrate` hook ([`DEPLOYMENT.md`](DEPLOYMENT.md#releases)): upgraded
when behind, left alone when ahead, since migrations are expand-only.

**Nothing newer than Postgres 16,** 17's features included, until the move to a
new VM (#362) is done and the old VM is deleted. The new one runs 18, and going
back means loading into 16. CI and the test database are on 16, so a newer
feature fails there.

**Not to be confused with** `data_migration.py`, the run-once *data* migration
framework (#85). That one reshapes rows, tracks its own completion, and is
independent of the Alembic schema chain.
