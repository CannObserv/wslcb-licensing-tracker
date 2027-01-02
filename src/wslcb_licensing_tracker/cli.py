"""Unified CLI entry point for the WSLCB Licensing Tracker.

All operational commands are exposed as click subcommands grouped by domain:

- ``ingest``: scrape, import-relayed, backfill-snapshots, backfill-diffs, generate-replay-extracts,
  backfill-addresses, renew-addresses, refresh-addresses, compress-snapshots, compress-diffs,
  compress-stragglers
- ``db``: check, rebuild-links, cleanup-redundant, reprocess-endorsements, reprocess-entities,
  reclassify-entities, relink-entities, ignore-jev, classify-entities
- ``admin``: add-user, list-users, remove-user
- ``ops``: backup, restore, restore-archive, rebuild-restore, rebuild-sync, rebuild-check

Top-level aliases exist for backward compatibility with the systemd
``wslcb-licensing-tracker-task@%i`` template (which passes a single token).  Both forms
work: ``wslcb scrape`` and ``wslcb ingest scrape``.

Usage::

    wslcb scrape                       # top-level alias (systemd compat)
    wslcb ingest scrape                # grouped form
    wslcb ingest import-relayed        # ingest operator-relayed captures (#201)
    wslcb ingest backfill-snapshots    # replay archived HTML
    wslcb ingest backfill-diffs        # replay diff archives
    wslcb ingest generate-replay-extracts  # write per-record provenance extracts (#154)
    wslcb ingest backfill-addresses    # validate un-validated + TTL-stale locations
    wslcb ingest renew-addresses       # daily: also spread renewal peaks early (#195)
    wslcb ingest refresh-addresses     # re-validate all locations
    wslcb ingest compress-snapshots    # compress .html snapshots to .html.gz in place
    wslcb ingest compress-diffs        # compress diff archive .txt files to .txt.gz in place
    wslcb ingest compress-stragglers   # weekly: both, for any straggler left in data/ (#200)
    wslcb db rebuild-links             # rebuild application→outcome links
    wslcb db check                     # run integrity checks
    wslcb db check --fix               # run checks and auto-fix safe issues
    wslcb db ignore-jev [--undo]       # roll back (or restore) Jev classifications (#206)
    wslcb db classify-entities [--dry-run]  # send unclassified entities to Jev (#207)
    wslcb admin add-user EMAIL         # add admin user
    wslcb admin list-users             # list admin users
    wslcb admin remove-user EMAIL      # remove admin user
    wslcb ops backup                   # nightly dump + data archive to GCS (#185; the timer's job)
    wslcb ops restore --list           # dumps in the backup bucket (docs/RECOVERY.md)
    wslcb ops restore-archive --prefix HOST --into DIR  # data/ files back from the archive
    wslcb ops rebuild-restore --object KEY  # roles, database and data/ files, in one command (#381)
    wslcb ops rebuild-sync             # ship the files the nightly archive still holds back
    wslcb ops rebuild-check --prefix HOST  # exit 0 when the restored host is sound

Uses PostgreSQL via SQLAlchemy async engine (Phase 6 migration, #94).
"""

import asyncio
import logging
import os
import socket
import subprocess
import sys
import tempfile
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import click
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncEngine

from . import config, tombstone_restore
from .address_validator import DAILY_VALIDATION_LIMIT, RENEWAL_RESERVE
from .address_validator import backfill_addresses as run_backfill_addresses
from .address_validator import refresh_addresses as run_refresh_addresses
from .address_validator import refresh_specific_addresses as run_refresh_specific_addresses
from .admin_audit import log_action
from .backfill_diffs import backfill_diffs as run_backfill_diffs
from .backfill_snapshots import backfill_from_snapshots as run_backfill_snapshots
from .checkin import CLASSIFY, SCRAPE, post_checkin
from .config import CONTACT_EMAIL_ENV, ENV_PREFIX, ContactEmailError, env, user_agent
from .couple_seed import SeedRefused, SeedResult, resolve_admin, seed_couples
from .db import DATA_DIR, DIFF_GLOB, SNAPSHOT_GLOB
from .disk_hygiene import CompressResult, compress_data_stragglers, compress_files
from .endorsements import reprocess_endorsements as run_reprocess_endorsements
from .engine import create_engine_from_env, get_db
from .entities import reclassify_entities as run_reclassify_entities
from .entities import reprocess_entities as run_reprocess_entities
from .entity_aliases import RelinkResult
from .entity_aliases import relink as run_relink
from .entity_classification import set_jev_ignored as run_set_jev_ignored
from .entity_wac_repair import strip_wac_suffixes as run_strip_wac_suffixes
from .integrity import print_report
from .integrity import run_all_checks as run_integrity_checks
from .jev_classifier import (
    Origin,
    RunSummary,
    awaiting_count,
    checkin_payload,
    exception_payload,
)
from .jev_classifier import classify_entities as run_classify_entities
from .jev_client import BATCH_SIZE
from .link_records import build_all_links as run_build_all_links
from .log_config import setup_logging
from .models import admin_users
from .parser import SECTION_DIR_MAP
from .relay import RelayResult, inbox_dir
from .relay import import_inbox as run_import_inbox
from .replay_extracts import generate_replay_extracts as run_generate_replay_extracts
from .scraper import ScrapeHealth, alert_variables, fault_key, ok_variables, scrape_health
from .scraper import cleanup_redundant_scrapes as run_cleanup_redundant
from .scraper import scrape as run_scrape

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _run_with_engine[T](coro_fn: Callable[[AsyncEngine], Awaitable[T]]) -> T:
    """Create an async engine, run *coro_fn(engine)*, dispose, return result."""
    engine = create_engine_from_env()

    async def _go() -> T:
        try:
            return await coro_fn(engine)
        finally:
            await engine.dispose()

    return asyncio.run(_go())


# ---------------------------------------------------------------------------
# Top-level group
# ---------------------------------------------------------------------------


@click.group(invoke_without_command=True)
@click.pass_context
def main(ctx: click.Context) -> None:
    """WSLCB Licensing Tracker — operational commands."""
    setup_logging()
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


# ---------------------------------------------------------------------------
# ingest group
# ---------------------------------------------------------------------------


@main.group()
def ingest() -> None:
    """Data ingestion commands (scrape, backfill)."""


@ingest.command()
@click.option(
    "--rate-limit",
    type=float,
    default=1.0,
    show_default=True,
    help="Seconds between address API calls.",
)
def scrape(rate_limit: float) -> None:
    """Run a live scrape of the WSLCB page."""
    host = socket.gethostname()

    async def _run(engine: AsyncEngine) -> None:
        # The co-status check-in (#196) goes as soon as the scrape decides,
        # before the backfill: that takes minutes and cannot fail the scrape.
        # post_checkin is sync httpx, so it runs off the event loop.
        try:
            outcome = await run_scrape(engine)
        except Exception as exc:
            await asyncio.to_thread(
                post_checkin,
                "alert",
                alert_variables(exc, await _scrape_history(engine), host),
                monitor=SCRAPE,
                environ=os.environ,
                metadata={"fault": fault_key(exc)},
            )
            raise  # the unit still fails: the check-in reports, never replaces
        await asyncio.to_thread(
            post_checkin, "ok", ok_variables(outcome, host), monitor=SCRAPE, environ=os.environ
        )
        await _post_ingest_classification(engine, origin="post_scrape", alert=True)
        # Post-scrape: standardize any new locations via the address API.
        # Failure here is non-fatal — the daily timer catches stragglers.
        try:
            async with get_db(engine) as conn:
                await run_backfill_addresses(conn, rate_limit=rate_limit)
        except Exception:  # noqa: BLE001 — intentionally broad; backfill failure is non-fatal
            logger.warning("Post-scrape address backfill failed", exc_info=True)

    _run_with_engine(_run)


async def _post_ingest_classification(engine: AsyncEngine, *, origin: Origin, alert: bool) -> None:
    """Classify new entities with Jev after an ingest (#207). Never raises.

    A no-op with the flag off. Ingestion never fails because of Jev: a failure
    is logged and, when *alert*, reported to the CLASSIFY monitor. Only ever
    ``alert`` from here — the weekly run is the one ``ok`` sender, and
    twice-daily oks would mask a dead timer. The relay import passes
    ``alert=False``: its unit has no check-in key (docs/MONITORING.md).
    """
    host = socket.gethostname()
    try:
        async with get_db(engine) as conn:
            summary = await run_classify_entities(conn, origin=origin)
        # The backlog isn't counted here (the weekly run does): it reads n/a.
        status, variables, metadata = checkin_payload(summary, backlog=None, host=host)
    except Exception as exc:  # noqa: BLE001 — Jev is never on the ingestion critical path
        logger.warning("Post-ingest Jev classification failed (%s)", origin, exc_info=True)
        status, variables, metadata = exception_payload(exc, host=host)
    if alert and status == "alert":
        await _classify_checkin(status, variables, metadata)


async def _classify_checkin(status: str, variables: dict, metadata: dict | None) -> None:
    """Post to the CLASSIFY monitor off the event loop (post_checkin is sync httpx)."""
    await asyncio.to_thread(
        post_checkin, status, variables, monitor=CLASSIFY, environ=os.environ, metadata=metadata
    )


async def _scrape_history(engine: AsyncEngine) -> ScrapeHealth | None:
    """The run history for a failure alert, or None when it can't be read.

    The database may be what failed; the alert goes without its history then.
    """
    try:
        async with get_db(engine) as conn:
            return await scrape_health(conn)
    except Exception:  # noqa: BLE001 — the alert matters more than its detail
        logger.warning("Could not read scrape history for the alert", exc_info=True)
        return None


@ingest.command("import-relayed")
@click.option(
    "--rate-limit",
    type=float,
    default=1.0,
    show_default=True,
    help="Seconds between address API calls.",
)
def import_relayed(rate_limit: float) -> None:
    """Import operator-relayed captures of the WSLCB page from the relay inbox.

    The inbox is ``CO_WSLCB_LICENSING_TRACKER_RELAY_INBOX``; unset, a release uses
    ``/var/lib/wslcb-licensing-tracker/relay-inbox`` and a checkout refuses.
    Exits 1 if any capture was rejected or failed. Never checks in to co-status: that
    monitor reports whether the server itself can reach WSLCB (#201).
    """
    inbox = inbox_dir(os.environ)

    async def _run(engine: AsyncEngine) -> list[RelayResult]:
        results = await run_import_inbox(engine, inbox)
        if any(r.status == "success" for r in results):
            # Same non-fatal post-ingest steps as the scrape, minus any check-in.
            await _post_ingest_classification(engine, origin="post_import", alert=False)
            try:
                async with get_db(engine) as conn:
                    await run_backfill_addresses(conn, rate_limit=rate_limit)
            except Exception:  # noqa: BLE001 — intentionally broad; backfill failure is non-fatal
                logger.warning("Post-import address backfill failed", exc_info=True)
        return results

    results = _run_with_engine(_run)
    if not results:
        click.echo("relay inbox: nothing to import")
    for r in results:
        click.echo(f"{r.name}: {r.status}" + (f": {r.reason}" if r.reason else ""))
    if any(r.status in ("rejected", "failed") for r in results):
        sys.exit(1)


@ingest.command("backfill-snapshots")
def backfill_snapshots() -> None:
    """Ingest records from archived HTML snapshots."""
    _run_with_engine(run_backfill_snapshots)


@ingest.command("backfill-diffs")
@click.option(
    "--section",
    type=click.Choice(list(SECTION_DIR_MAP.keys())),
    default=None,
    help="Process only this section subdirectory.",
)
@click.option(
    "--file",
    "single_file",
    default=None,
    help="Replay a single diff file (section inferred from its name).",
)
@click.option("--limit", type=int, default=None, help="Replay at most N diff files.")
@click.option("--dry-run", is_flag=True, help="Parse and count, no writes.")
def backfill_diffs(
    section: str | None,
    single_file: str | None,
    limit: int | None,
    dry_run: bool,
) -> None:
    """Ingest records from unified-diff archives via chain replay (#151)."""
    result = _run_with_engine(
        lambda engine: run_backfill_diffs(
            engine,
            section=section,
            single_file=single_file,
            limit=limit,
            dry_run=dry_run,
        )
    )
    if dry_run:
        click.echo(
            f"[dry-run] Replayed {result['inserted']:,} record(s)"
            f" from {result['files_processed']:,} file(s);"
            " records already ingested are skipped on a live run."
        )
    else:
        click.echo(
            f"Processed {result['files_processed']:,} file(s): "
            f"{result['inserted']:,} inserted, {result['skipped']:,} skipped, "
            f"{result['errors']:,} errors."
        )


@ingest.command("generate-replay-extracts")
@click.option(
    "--section",
    type=click.Choice(list(SECTION_DIR_MAP.keys())),
    default=None,
    help="Process only this section subdirectory.",
)
@click.option("--dry-run", is_flag=True, help="Replay and count, no writes.")
def generate_replay_extracts(section: str | None, dry_run: bool) -> None:
    """Generate replay-derived provenance extracts + co_replay sources (#154)."""
    result = _run_with_engine(
        lambda engine: run_generate_replay_extracts(engine, section=section, dry_run=dry_run)
    )
    if dry_run:
        click.echo(f"[dry-run] Replayed {result['records']:,} record(s); nothing written.")
    else:
        click.echo(
            f"Replayed {result['records']:,} record(s): "
            f"{result['written']:,} extract(s) written, {result['linked']:,} linked, "
            f"{result['unmatched']:,} unmatched, {result['collisions']:,} collisions, "
            f"{result['errors']:,} errors."
        )


@ingest.command("backfill-addresses")
@click.option(
    "--rate-limit",
    type=float,
    default=1.0,
    show_default=True,
    help="Seconds between API calls.",
)
def backfill_addresses(rate_limit: float) -> None:
    """Validate un-validated locations, and renew any past the TTL (daily-capped)."""

    async def _run(engine: AsyncEngine) -> None:
        async with get_db(engine) as conn:
            await run_backfill_addresses(conn, rate_limit=rate_limit)

    _run_with_engine(_run)


@ingest.command("renew-addresses")
@click.option(
    "--rate-limit",
    type=float,
    default=1.0,
    show_default=True,
    help="Seconds between API calls.",
)
@click.option(
    "--budget-reserve",
    type=click.IntRange(min=0, max=DAILY_VALIDATION_LIMIT),
    default=RENEWAL_RESERVE,
    show_default=True,
    help="Calls of the rolling 24h validation limit kept for the scrape and relay-import hooks.",
)
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=None,
    help="Validate at most this many locations (a canary).",
)
@click.option("--dry-run", is_flag=True, help="Log what would be validated; call nothing.")
def renew_addresses(
    rate_limit: float, budget_reserve: int, limit: int | None, dry_run: bool
) -> None:
    """Daily: backfill-addresses, then renew early from due days over the fill rate (#195).

    Spends the rolling 24h limit less the reserve. Past the new and due rows it
    takes, earliest due first, the rows beyond that same number on their due
    day, so renewal peaks are spread into the days before them.
    """

    async def _run(engine: AsyncEngine) -> None:
        async with get_db(engine) as conn:
            await run_backfill_addresses(
                conn,
                rate_limit=rate_limit,
                daily_limit=DAILY_VALIDATION_LIMIT,
                reserve=budget_reserve,
                early_level=DAILY_VALIDATION_LIMIT - budget_reserve,
                limit=limit,
                dry_run=dry_run,
            )

    _run_with_engine(_run)


@ingest.command("refresh-addresses")
@click.option(
    "--rate-limit",
    type=float,
    default=0.2,
    show_default=True,
    help="Seconds between API calls.",
)
@click.option(
    "--location-ids",
    default=None,
    type=click.Path(exists=True),
    help="File of newline-separated location IDs to re-validate, run in file order.",
)
@click.option(
    "--budget-reserve",
    type=click.IntRange(min=0),
    default=None,
    help="With --location-ids: run only what the rolling 24h validation limit allows,"
    " keeping this many calls for the scrape hooks.",
)
def refresh_addresses(
    rate_limit: float, location_ids: str | None, budget_reserve: int | None
) -> None:
    """Re-validate locations via the address API."""
    if budget_reserve is not None and not location_ids:
        msg = "--budget-reserve needs --location-ids"
        raise click.UsageError(msg)
    ids: list[int] | None = None
    if location_ids:
        with Path(location_ids).open() as fh:
            ids = [int(line.strip()) for line in fh if line.strip()]

    async def _run(engine: AsyncEngine) -> None:
        async with get_db(engine) as conn:
            if ids is not None:
                await run_refresh_specific_addresses(
                    conn,
                    ids,
                    rate_limit=rate_limit,
                    daily_limit=None if budget_reserve is None else DAILY_VALIDATION_LIMIT,
                    reserve=budget_reserve or 0,
                )
            else:
                await run_refresh_addresses(conn, rate_limit=rate_limit)

    _run_with_engine(_run)


def _report_compress_result(
    noun: str, orphan_ext: str, result: CompressResult, dry_run: bool
) -> None:
    """Echo a summary line for a compress-* command, matching the compress-snapshots format."""
    if dry_run:
        summary = (
            f"[dry-run] Would compress {result.compressed} {noun}(s), "
            f"{result.skipped} already compressed."
        )
        if result.would_unlink:
            summary += f" {result.would_unlink} orphaned .{orphan_ext} would be removed."
        click.echo(summary)
    else:
        click.echo(
            f"Compressed {result.compressed} {noun}(s), {result.skipped} already compressed. "
            f"Freed {result.saved_bytes / 1_048_576:.1f} MB."
        )


@ingest.command("compress-snapshots")
@click.option("--dry-run", is_flag=True, help="Report what would be compressed without writing.")
def compress_snapshots(dry_run: bool) -> None:
    """Compress existing .html snapshots to .html.gz in place.

    One-time migration: converts all uncompressed HTML snapshots under
    data/wslcb/licensinginfo/ to gzip-compressed .html.gz files, then
    removes the originals.  Safe to re-run — already-compressed files are
    skipped.
    """
    html_files = sorted(DATA_DIR.glob(SNAPSHOT_GLOB))
    if not html_files:
        click.echo("No uncompressed snapshots found.")
        return

    result = compress_files(html_files, dry_run)
    _report_compress_result("snapshot", "html", result, dry_run)


@ingest.command("compress-diffs")
@click.option("--dry-run", is_flag=True, help="Report what would be compressed without writing.")
def compress_diffs(dry_run: bool) -> None:
    """Compress existing diff archive .txt files to .txt.gz in place.

    One-time migration: converts all uncompressed diff files under
    data/wslcb/licensinginfo-diffs/ to gzip-compressed .txt.gz files, then
    removes the originals.  Safe to re-run — already-compressed files are
    skipped.  See #137.
    """
    txt_files = sorted(DATA_DIR.glob(DIFF_GLOB))
    if not txt_files:
        click.echo("No uncompressed diffs found.")
        return

    result = compress_files(txt_files, dry_run)
    _report_compress_result("diff", "txt", result, dry_run)


@ingest.command("compress-stragglers")
@click.option("--dry-run", is_flag=True, help="Report what would be compressed without writing.")
def compress_stragglers(dry_run: bool) -> None:
    """Compress any uncompressed snapshot or diff archive left in data/.

    The weekly wslcb-licensing-tracker-compress-stragglers.timer job (#200): compress-snapshots
    and compress-diffs in one pass. The scraper and relay write .gz directly,
    so this only catches a hand-placed file or an interrupted compress.
    """
    result = compress_data_stragglers(dry_run=dry_run)
    if result["snapshots"] is None and result["diffs"] is None:
        click.echo("No uncompressed snapshots or diffs found.")
        return
    if result["snapshots"] is not None:
        _report_compress_result("snapshot", "html", result["snapshots"], dry_run)
    if result["diffs"] is not None:
        _report_compress_result("diff", "txt", result["diffs"], dry_run)


# ---------------------------------------------------------------------------
# db group
# ---------------------------------------------------------------------------


@main.group()
def db() -> None:
    """Database maintenance commands."""


@db.command()
@click.option("--fix", is_flag=True, help="Auto-fix safe issues.")
def check(fix: bool) -> None:
    """Run database integrity checks."""

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            return await run_integrity_checks(conn, fix=fix)

    report = _run_with_engine(_run)
    issues = print_report(report)
    if issues:
        sys.exit(1)


@db.command("rebuild-links")
def rebuild_links() -> None:
    """Rebuild all application-outcome links."""

    async def _run(engine: AsyncEngine) -> None:
        async with get_db(engine) as conn:
            await run_build_all_links(conn)
            await conn.commit()

    _run_with_engine(_run)


@db.command("cleanup-redundant")
@click.option("--keep-files", is_flag=True, help="Don't delete snapshot files from disk.")
def cleanup_redundant(keep_files: bool) -> None:
    """Remove data from scrapes that found no new records."""
    result = _run_with_engine(
        lambda engine: run_cleanup_redundant(engine, delete_files=not keep_files)
    )
    if result["scrape_logs"] == 0:
        click.echo("Nothing to clean up.")
    else:
        click.echo(
            f"Cleaned {result['scrape_logs']} redundant scrape(s): "
            f"{result['files']} snapshot files removed."
        )


@db.command("reprocess-endorsements")
@click.option("--record-id", type=int, default=None, help="Only reprocess this record ID.")
@click.option("--code", default=None, help="Only reprocess records with this license-type code.")
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def reprocess_endorsements(record_id: int | None, code: str | None, dry_run: bool) -> None:
    """Regenerate record_endorsements from current code mappings."""

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            result = await run_reprocess_endorsements(
                conn,
                record_id=record_id,
                code=code,
                dry_run=dry_run,
            )
            if not dry_run:
                await conn.commit()
            return result

    result = _run_with_engine(_run)
    if dry_run:
        click.echo(f"[dry-run] Would process {result['records_processed']:,} record(s).")
    else:
        click.echo(
            f"Reprocessed {result['records_processed']:,} record(s); "
            f"{result['endorsements_linked']:,} endorsement link(s) written."
        )


@db.command("reprocess-entities")
@click.option(
    "--record-id",
    "record_ids",
    type=int,
    multiple=True,
    help="Only reprocess this record ID (repeatable).",
)
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def reprocess_entities(record_ids: tuple[int, ...], dry_run: bool) -> None:
    """Regenerate record_entities from current applicants data.

    Couple verdicts (#269) are applied as member links.
    """

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            result = await run_reprocess_entities(
                conn,
                record_ids=list(record_ids) or None,
                dry_run=dry_run,
            )
            if not dry_run:
                await conn.commit()
            return result

    result = _run_with_engine(_run)
    if dry_run:
        click.echo(f"[dry-run] Would process {result['records_processed']:,} record(s).")
    else:
        click.echo(
            f"Reprocessed {result['records_processed']:,} record(s); "
            f"{result['entities_linked']:,} entity link(s) written."
        )


@db.command("relink-entities")
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def relink_entities(dry_run: bool) -> None:
    """Rebuild the rule-made entity alias rows, link keys and record-link parties.

    Rules: the global format key (#262), then the licence-scoped middle-name
    rule (#265).  Operator links and dismissals are never touched.  Idempotent: a second
    run changes nothing.  Run after a migration or a rule change; ingest,
    reprocess-entities and classification changes relink as they go.
    """

    async def _run(engine: AsyncEngine) -> RelinkResult:
        async with get_db(engine) as conn:
            result = await run_relink(conn, dry_run=dry_run)
            if not dry_run:
                await conn.commit()
            return result

    r = _run_with_engine(_run)
    tag = "[dry-run] " if dry_run else ""
    click.echo(f"{tag}Format-key groups:")
    for kind in sorted(r.groups):
        click.echo(f"  {kind}: {r.groups[kind]:,} group(s), {r.variants.get(kind, 0):,} variant(s)")
    verb = "Would write" if dry_run else "Wrote"
    click.echo(
        f"{tag}{verb} rule rows: {r.inserted:,} inserted, {r.deleted:,} deleted, "
        f"{r.kept:,} kept; {r.keys_updated:,} link key(s) updated."
    )
    click.echo(
        f"Skipped: {r.skipped_dismissed:,} blocked by a dismissal, "
        f"{r.skipped_cycle:,} would close a cycle."
    )
    m = r.middle
    click.echo(
        f"{tag}Middle names: {m.rows:,} row(s), {m.variants:,} variant(s), "
        f"{m.licences:,} licence(s); {m.conflicts:,} conflicting group(s) left for review; "
        f"skipped {m.skipped_role:,} with no shared role, {m.skipped_dismissed:,} dismissed."
    )
    if dry_run:
        click.echo("Record-link parties: computed on the real run.")
    else:
        click.echo(f"Record-link parties: {r.parties_updated:,} updated.")


@db.command("seed-couple-splits")
@click.option("--dry-run", is_flag=True, help="Report what would change, then roll back.")
@click.option(
    "--admin-email",
    default=None,
    help="The approving admin account; defaults to the only admin there is.",
)
def seed_couple_splits(dry_run: bool, admin_email: str | None) -> None:
    """Apply the operator-approved #246 verdicts on the 14 couple names (#269).

    Writes 9 split and 3 keep verdicts and 2 trust classifications through the
    audited paths, then reprocesses and relinks the names' records, in one
    transaction.  Refuses (nothing written) if any of the 14 entities was
    renamed, deleted or already decided; once applied, a rerun changes nothing.
    Back up the affected rows first (docs/COUPLE_SPLITS.md, *The seeded pass*).
    """

    async def _run(engine: AsyncEngine) -> SeedResult:
        async with get_db(engine) as conn:
            email = await resolve_admin(conn, admin_email)
            result = await seed_couples(conn, admin_email=email, dry_run=dry_run)
            if not dry_run and not result.already_applied:
                await conn.commit()
            return result

    try:
        r = _run_with_engine(_run)
    except SeedRefused as e:
        click.echo(f"Refused: {e}")
        sys.exit(1)
    if r.already_applied:
        click.echo("Already applied: all 12 verdicts match the table; nothing written.")
        return
    tag = "[dry-run] " if dry_run else ""
    verb = "Would write" if dry_run else "Wrote"
    click.echo(
        f"{tag}{verb} {r.splits} split and {r.keeps} keep verdict(s), "
        f"{r.trusts} trust classification(s)."
    )
    click.echo(
        f"{tag}Records reprocessed: {r.records:,}; member links: {r.member_links:,}; "
        f"new person entities: {len(r.new_entities)}."
    )
    for name in r.new_entities:
        click.echo(f"    new: {name}")
    click.echo(f"{tag}Printed links unchanged: {'yes' if r.printed_unchanged else 'NO'}.")
    if dry_run:
        click.echo("Dry run: rolled back, nothing written.")


@db.command("restore-tombstones")
@click.option(
    "--backup",
    "backup_dir",
    required=True,
    type=click.Path(file_okay=False, path_type=Path),
    help="The remediation backup holding the purged rows (e.g. #214's).",
)
@click.option("--dry-run", is_flag=True, help="Report what would change, then roll back.")
@click.option(
    "--admin-email",
    default=None,
    help="The admin the audit rows name; defaults to the only admin there is.",
)
def restore_tombstones(backup_dir: Path, dry_run: bool, admin_email: str | None) -> None:
    """Recreate non-names a pre-#261 reclassify purged, as tombstones (#261).

    Reads entities.jsonl and entity_classifications.jsonl from --backup and
    recreates each entity whose latest manual answer there is not_a_name:
    original id, name and dates, its manual row with the original author,
    and one audit row.  It links nothing.  Refuses (nothing written) on a
    conflict; a rerun reports what is already restored.  Back up first
    (docs/TOMBSTONES.md).
    """

    async def _run(engine: AsyncEngine) -> tombstone_restore.RestoreResult:
        async with get_db(engine) as conn:
            email = await resolve_admin(conn, admin_email)
            result = await tombstone_restore.restore_tombstones(
                conn, backup_dir, admin_email=email, dry_run=dry_run
            )
            if not dry_run and result.restored:
                await conn.commit()
            return result

    try:
        r = _run_with_engine(_run)
    except (SeedRefused, tombstone_restore.RestoreRefused) as e:
        click.echo(f"Refused: {e}")
        sys.exit(1)
    tag = "[dry-run] " if dry_run else ""
    verb = "Would restore" if dry_run else "Restored"
    click.echo(f"{tag}{verb} {len(r.restored)} tombstone(s).")
    for eid, name in r.restored:
        click.echo(f"    {eid:>7} {name}")
    if r.already:
        click.echo(f"Already restored: {len(r.already)}.")
        for eid, name in r.already:
            click.echo(f"    {eid:>7} {name}")
    if dry_run:
        click.echo("Dry run: rolled back, nothing written.")


@db.command("reclassify-entities")
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def reclassify_entities(dry_run: bool) -> None:
    """Re-apply the regex classifier, re-resolve classifications, drop regex-noise entities.

    Operator-confirmed non-names are kept as tombstones and lose any record
    links they still have (#261).

    reprocess-entities never updates an existing entity's type; this does,
    through the resolver: manual decisions and Jev answers are kept (#206).
    Idempotent. Back up entities/record_entities before a real run.
    """

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            result = await run_reclassify_entities(conn, dry_run=dry_run)
            if not dry_run:
                await conn.commit()
            return result

    r = _run_with_engine(_run)
    prefix = "[dry-run] Would reclassify" if dry_run else "Reclassified"
    click.echo(f"{prefix} {r['reclassified']:,} of {r['entities_examined']:,} entities.")
    for key, n in sorted(r["transitions"].items()):
        click.echo(f"  {key}: {n:,}")
    for c in r["reclassified_sample"]:
        click.echo(f"    {c['id']:>7} {c['old']} -> {c['new']} ({c['category']}): {c['name']}")
    wrote = "[dry-run] Would write" if dry_run else "Wrote"
    click.echo(
        f"{wrote} {r['regex_rows_written']:,} regex row(s); "
        f"{r['subtype_changes']:,} subtype change(s)."
    )
    prefix = "[dry-run] Would remove" if dry_run else "Removed"
    click.echo(
        f"{prefix} {r['noise_entities']:,} non-name entities ({r['noise_links']:,} record link(s))."
    )
    for n in r["noise_sample"]:
        click.echo(f"    {n['id']:>7} {n['name']}")
    kept = "[dry-run] Would keep" if dry_run else "Kept"
    click.echo(
        f"{kept} {r['protected_noise_skipped']:,} noise-named entities with a manual decision "
        f"or open flag (protected)."
    )
    unlink = "[dry-run] Would unlink" if dry_run else "Unlinked"
    click.echo(
        f"{unlink} {r['tombstone_links']:,} record link(s) from "
        f"{r['tombstones']:,} operator-confirmed non-name(s), kept as tombstones (#261)."
    )


@db.command("strip-wac-suffixes")
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def strip_wac_suffixes(dry_run: bool) -> None:
    """Rename or merge entities whose names carry an appended PER WAC 314-... annotation (#211).

    One-off repair for entities created before ingest stripped the annotation.
    Merges keep manual rows and review flags (#206). An apply commits only if
    every affected record re-extracts to its links and no suffixed name is
    left; otherwise it rolls back and exits 1. Back up entities,
    record_entities, entity_classifications and entity_review_flags first.
    """

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            result = await run_strip_wac_suffixes(conn, dry_run=dry_run)
            if not dry_run and not result["unmatched_records"] and not result["remaining"]:
                await conn.commit()
            return result

    r = _run_with_engine(_run)
    rename, merge = (
        ("[dry-run] Would rename", "[dry-run] Would merge") if dry_run else ("Renamed", "Merged")
    )
    click.echo(f"{rename} {len(r['renamed']):,} entit(ies) in place:")
    for x in r["renamed"]:
        click.echo(f"    {x['id']:>7} {x['old']} -> {x['new']}")
    click.echo(f"{merge} {len(r['merged']):,} entit(ies) into a clean twin:")
    for x in r["merged"]:
        click.echo(f"    {x['id']:>7} {x['name']} -> {x['into']} {x['into_name']}")
    click.echo(
        f"{r['links']:,} record link(s); {r['regex_rows_written']:,} regex row(s); "
        f"{r['resolved_changes']:,} resolved change(s)."
    )
    if r["skipped_noise"]:
        click.echo(f"Left {len(r['skipped_noise']):,} annotation-only name(s) to reclassify:")
        for x in r["skipped_noise"]:
            click.echo(f"    {x['id']:>7} {x['name']}")
    click.echo(
        f"Verify: {r['records_checked']:,} record(s) checked, "
        f"{len(r['unmatched_records']):,} unmatched; "
        f"{r['remaining']:,} suffixed name(s) remaining."
    )
    for u in r["unmatched_records"]:
        click.echo(
            f"    record {u['record_id']} {u['role']}: expected {u['expected']}, "
            f"linked {u['linked']}"
        )
    if r["unmatched_records"] or r["remaining"]:
        if not dry_run:
            click.echo("Verification failed: rolled back, nothing written.")
        sys.exit(1)


@db.command("ignore-jev")
@click.option("--model", default=None, help="Only rows from this Jev model ID.")
@click.option("--undo", is_flag=True, help="Restore previously ignored Jev rows.")
@click.option("--dry-run", is_flag=True, help="Report what would change without writing.")
def ignore_jev(model: str | None, undo: bool, dry_run: bool) -> None:
    """Ignore stored Jev classifications and re-resolve (reversible; deletes nothing).

    Affected entities fall back to their manual or regex answer. --undo
    restores the ignored rows.
    """

    async def _run(engine: AsyncEngine) -> dict:
        async with get_db(engine) as conn:
            savepoint = await conn.begin_nested() if dry_run else None
            result = await run_set_jev_ignored(conn, ignored=not undo, model=model)
            if savepoint is not None:
                await savepoint.rollback()
            else:
                await conn.commit()
            return result

    r = _run_with_engine(_run)
    prefix = "[dry-run] " if dry_run else ""
    verb = "Restored" if undo else "Ignored"
    click.echo(
        f"{prefix}{verb} {r['rows']:,} jev row(s) across {r['entities']:,} entities; "
        f"{r['changed']:,} resolved classification(s) changed."
    )


def _read_ids_file(path: Path) -> list[int]:
    ids = []
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line:
            continue
        try:
            ids.append(int(line))
        except ValueError:
            msg = f"--ids-file: {line!r} is not an entity id"
            raise click.UsageError(msg) from None
    return ids


@db.command("classify-entities")
@click.option("--refresh-all", is_flag=True, help="Re-query every entity (paid).")
@click.option(
    "--refresh-model", metavar="MODEL", default=None, help="Re-query entities this model answered."
)
@click.option(
    "--ids-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Re-query these entity ids (one per line).",
)
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=None,
    help="Send at most N names (default: the per-run cap). Above the entity count for a backfill.",
)
@click.option("--dry-run", is_flag=True, help="Count and estimate cost; send nothing.")
def classify_entities(
    refresh_all: bool,
    refresh_model: str | None,
    ids_file: Path | None,
    limit: int | None,
    dry_run: bool,
) -> None:
    """Send entities to Jev for classification (#207).

    Default: entities with no Jev answer yet (classify once). The refresh
    options re-query; all of them skip entities with a manual classification.
    Does nothing unless CO_WSLCB_LICENSING_TRACKER_ENABLE_JEV_CLASSIFICATION
    is set; --dry-run works either way. A default-mode run (the weekly timer)
    checks in to the CLASSIFY co-status monitor.
    """
    mode, ids = _classify_mode(refresh_all, refresh_model, ids_file)
    checks_in = mode == "unclassified" and not dry_run
    host = socket.gethostname()

    async def _run(engine: AsyncEngine) -> RunSummary:
        try:
            async with get_db(engine) as conn:
                summary = await run_classify_entities(
                    conn,
                    origin="cli",
                    mode=mode,
                    model_filter=refresh_model,
                    ids=ids,
                    limit=limit,
                    dry_run=dry_run,
                )
                backlog = await awaiting_count(conn) if checks_in else 0
        except Exception as exc:
            if checks_in:
                await _classify_checkin(*exception_payload(exc, host=host))
            raise  # the unit still fails: the check-in reports, never replaces
        if checks_in:
            await _classify_checkin(*checkin_payload(summary, backlog=backlog, host=host))
        return summary

    _report_classification(_run_with_engine(_run))


def _classify_mode(
    refresh_all: bool, refresh_model: str | None, ids_file: Path | None
) -> tuple[str, list[int] | None]:
    """The ``classify_entities`` mode and ids for the CLI's refresh options."""
    if sum((refresh_all, refresh_model is not None, ids_file is not None)) > 1:
        msg = "--refresh-all, --refresh-model and --ids-file are mutually exclusive"
        raise click.UsageError(msg)
    if refresh_all:
        return "refresh_all", None
    if refresh_model is not None:
        return "refresh_model", None
    if ids_file is not None:
        return "ids", _read_ids_file(ids_file)
    return "unclassified", None


def _report_classification(s: RunSummary) -> None:
    """Print a classify-entities run's summary; exit 1 on an error or a failed batch."""
    if s.dry_run:
        requests = -(-s.candidates // BATCH_SIZE)
        click.echo(
            f"[dry-run] Would send {s.candidates:,} name(s) in {requests:,} request(s); "
            f"est. ${s.estimated_cost_usd:.4f}"
        )
        return
    if not s.enabled:
        click.echo(
            "Jev classification disabled (CO_WSLCB_LICENSING_TRACKER_ENABLE_JEV_CLASSIFICATION); "
            "nothing sent."
        )
        return
    if s.skipped_locked:
        click.echo("Skipped: another classification run holds the lock.")
        return
    click.echo(
        f"Sent {s.names_sent:,} name(s): {s.batches_ok:,} ok, {s.batches_failed:,} failed "
        f"batch(es); {s.input_tokens:,} tokens (~${s.estimated_cost_usd:.4f}); model {s.model}."
    )
    if s.error:
        click.echo(f"Error: {s.error}", err=True)
    if s.error or s.batches_failed:
        sys.exit(1)


# ---------------------------------------------------------------------------
# admin group
# ---------------------------------------------------------------------------


@main.group()
def admin() -> None:
    """Admin user management."""


@admin.command("add-user")
@click.argument("email")
def admin_add_user(email: str) -> None:
    """Add an admin user by email."""
    email = email.strip().lower()

    async def _run(engine: AsyncEngine) -> None:
        async with get_db(engine) as conn:
            existing = (
                await conn.execute(
                    select(admin_users.c.id).where(func.lower(admin_users.c.email) == email)
                )
            ).fetchone()
            if existing:
                click.echo(f"User already exists: {email}")
                return
            result = await conn.execute(
                pg_insert(admin_users)
                .values(email=email, created_by="cli")
                .returning(admin_users.c.id)
            )
            new_id = result.scalar_one()
            await log_action(
                conn,
                email="cli",
                action="admin_user.add",
                target_type="admin_user",
                target_id=new_id,
                details={"added_email": email},
            )
            await conn.commit()
        click.echo(f"Added admin user: {email}")

    _run_with_engine(_run)


@admin.command("list-users")
def admin_list_users() -> None:
    """List all admin users."""

    async def _run(engine: AsyncEngine) -> list:
        async with get_db(engine) as conn:
            result = await conn.execute(
                select(
                    admin_users.c.email,
                    admin_users.c.role,
                    admin_users.c.created_at,
                    admin_users.c.created_by,
                ).order_by(admin_users.c.created_at)
            )
            return result.fetchall()

    rows = _run_with_engine(_run)
    if not rows:
        click.echo("No admin users.")
        return
    click.echo(f"{'Email':<40} {'Role':<10} {'Created At':<20} {'Created By'}")
    click.echo("-" * 90)
    for email, role, created_at, created_by in rows:
        click.echo(f"{email:<40} {role:<10} {created_at:<20} {created_by}")


@admin.command("remove-user")
@click.argument("email")
def admin_remove_user(email: str) -> None:
    """Remove an admin user by email."""
    email = email.strip().lower()

    async def _run(engine: AsyncEngine) -> str | None:
        """Return error message string on failure, None on success."""
        async with get_db(engine) as conn:
            row = (
                await conn.execute(
                    select(admin_users.c.id).where(func.lower(admin_users.c.email) == email)
                )
            ).fetchone()
            if not row:
                return f"User not found: {email}"
            count = (await conn.execute(select(func.count()).select_from(admin_users))).scalar_one()
            if count <= 1:
                return "Cannot remove the last admin user."
            await conn.execute(delete(admin_users).where(func.lower(admin_users.c.email) == email))
            await log_action(
                conn,
                email="cli",
                action="admin_user.remove",
                target_type="admin_user",
                target_id=row[0],
                details={"removed_email": email},
            )
            await conn.commit()
            return None

    error = _run_with_engine(_run)
    if error:
        click.echo(error)
        sys.exit(1)
    click.echo(f"Removed admin user: {email}")


# ---------------------------------------------------------------------------
# ops group
# ---------------------------------------------------------------------------


@main.group()
def ops() -> None:
    """Operational maintenance commands (backup, restore, user-agent)."""


@ops.command("user-agent")
@click.option(
    "--env-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Read the contact email from this env file (that one key only, never sourced).",
)
def user_agent_cmd(env_file: Path | None) -> None:
    """Print the User-Agent every outbound client sends (#243).

    The relay's Mac fetches WSLCB with it: ``relay-capture.sh`` asks over ssh
    with ``--env-file /etc/wslcb-licensing-tracker/.env``. Exits non-zero,
    printing nothing on stdout, when the contact email is unset or malformed.
    """
    environ = dict(os.environ)
    if env_file is not None:
        prefix = f"{CONTACT_EMAIL_ENV}="
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith(prefix):
                environ[CONTACT_EMAIL_ENV] = line[len(prefix) :].strip().strip("\"'")
    try:
        click.echo(user_agent(environ))
    except ContactEmailError as exc:
        raise click.ClickException(str(exc)) from exc


def _required(ctx: click.Context, param: click.Parameter, value: str | None) -> str:
    """Refuse an option whose env-var default is unset, as ``required=True`` would."""
    if not value:
        raise click.MissingParameter(ctx=ctx, param=param)
    return value


def _restore():  # noqa: ANN202 — returns the module
    """The restore module, imported on use.

    It and ``backup`` load the GCS SDK, and every ``wslcb`` command — the
    scraper's timer too — imports this module: loading it at the top would
    fail scrapes on a venv not yet synced to the dependency, and cost them its
    memory on a swapless host (#175).
    """
    from . import restore  # noqa: PLC0415

    return restore


@ops.command("backup")
@click.option("--database", default="wslcb", help="Database name (a DSN in tests).")
def backup(database: str) -> None:
    """Dump the database and mirror data/ to GCS, then check in (#185).

    The nightly wslcb-licensing-tracker-backup.service job. Reads the backup and archive
    buckets (.env.example); exits non-zero unless everything in scope shipped.
    """
    from .backup import main as run_backup_job  # noqa: PLC0415 — see _restore()

    sys.exit(run_backup_job(database=database))


@ops.command("restore")
@click.option("--list", "list_", is_flag=True, help="List dumps and exit.")
@click.option("--latest", is_flag=True, help="The newest dump of --prefix's host.")
@click.option("--object", "key", metavar="KEY", help="A dump by its object key.")
@click.option("--prefix", metavar="HOST", help="Whose dumps (required with --latest).")
@click.option(
    "--into",
    metavar="DATABASE",
    help="Restore into this existing, empty database: a name or a DSN (its password "
    "goes by PGPASSWORD, never argv; refused with --run-as, which means peer auth).",
)
@click.option(
    "--download-only",
    metavar="DIR",
    type=click.Path(path_type=Path),
    help="Fetch and verify only, into a private directory.",
)
@click.option("--run-as", metavar="USER", help="OS user pg_restore runs as (peer auth).")
@click.option(
    "--bucket",
    default=lambda: env(f"{ENV_PREFIX}BACKUP_BUCKET"),
    callback=_required,
    help=f"Dump bucket (default: ${ENV_PREFIX}BACKUP_BUCKET).",
)
def restore_cmd(  # noqa: PLR0913 — one click option each
    list_: bool,
    latest: bool,
    key: str | None,
    prefix: str | None,
    into: str | None,
    download_only: Path | None,
    run_as: str | None,
    bucket: str,
) -> None:
    """Bring a shipped dump back (#185). The runbook is docs/RECOVERY.md."""
    restore = _restore()
    from .backup import iso  # noqa: PLC0415 — see _restore()

    if sum((list_, latest, key is not None)) != 1:
        msg = "say which: exactly one of --list, --latest, --object KEY"
        raise click.UsageError(msg)
    if latest and not prefix:
        msg = "say whose: --latest needs --prefix HOST, the host that shipped the dump"
        raise click.UsageError(msg)
    if not list_ and (into is None) == (download_only is None):
        msg = "say where: exactly one of --into DATABASE, --download-only DIR"
        raise click.UsageError(msg)
    if into is not None:
        try:
            # Printed below as the target: the DSN without its password.
            target, _ = restore.check_target(into, run_as)
        except restore.RestoreError as exc:
            raise click.UsageError(str(exc)) from None
    try:
        # Inside the try: a missing or revoked key raises from google.auth here.
        client = restore.make_client()
        if list_:
            for snapshot in restore.list_snapshots(client, bucket, prefix):
                meta = snapshot.metadata
                click.echo(
                    " ".join(
                        [
                            snapshot.name,
                            *(f"{f}={meta.get(f, '')}" for f in restore.LISTED_METADATA),
                            f"created={iso(snapshot.created) if snapshot.created else ''}",
                            *(["SUSPECT(named after its creation)"] if snapshot.suspect else []),
                        ]
                    )
                )
            return
        key = key or restore.latest_key(client, bucket, prefix)
        if download_only is not None:
            path = restore.fetch(client, bucket, key, download_only, runner=subprocess.run)
            click.echo(f"verified: {path}")
            return
        with tempfile.TemporaryDirectory(prefix="wslcb-restore-") as work:
            path = restore.fetch(client, bucket, key, Path(work), runner=subprocess.run)
            restore.restore_into(path, into, run_as=run_as, runner=subprocess.run)
    except Exception as exc:  # noqa: BLE001 — reported, then exit 1
        # One exit and one sentence for every failure, whatever raised it: a
        # traceback is the wrong thing to hand an operator mid-incident.
        error = (
            str(exc) if isinstance(exc, restore.RestoreError) else f"{type(exc).__name__}: {exc}"
        )
        logger.error("Restore failed: %s", error)  # noqa: TRY400 — one sentence, no traceback
        click.echo(f"restore failed: {error}", err=True)
        sys.exit(1)
    click.echo(f"restored gs://{bucket}/{key} into {target}")
    click.echo("next: compare it with the dump (docs/RECOVERY-REHEARSALS.md, Drill)")


@ops.command("restore-archive")
@click.option("--prefix", metavar="HOST", required=True, help="Whose archive.")
@click.option(
    "--into",
    metavar="DIR",
    type=click.Path(path_type=Path),
    required=True,
    help="A private directory to write data/-relative paths under.",
)
@click.option("--path", "subtree", default="", help="Only files under this data/-relative path.")
@click.option(
    "--bucket",
    default=lambda: env(f"{ENV_PREFIX}ARCHIVE_BUCKET"),
    callback=_required,
    help=f"Archive bucket (default: ${ENV_PREFIX}ARCHIVE_BUCKET).",
)
def restore_archive(prefix: str, into: Path, subtree: str, bucket: str) -> None:
    """Bring data/ files back from the archive bucket, md5-checked (#185)."""
    restore = _restore()
    try:
        count = restore.fetch_archive(restore.make_client(), bucket, prefix, into, path=subtree)
    except Exception as exc:  # noqa: BLE001 — reported, then exit 1
        error = (
            str(exc) if isinstance(exc, restore.RestoreError) else f"{type(exc).__name__}: {exc}"
        )
        logger.error("Archive restore failed: %s", error)  # noqa: TRY400 — as above
        click.echo(f"restore failed: {error}", err=True)
        sys.exit(1)
    click.echo(f"restored {count} file(s) into {into}")


def _rebuild():  # noqa: ANN202 — returns the module
    """The rebuild module, imported on use, as :func:`_restore`'s is; root only.

    The key is root's alone, and the restore becomes ``postgres`` and the data
    directory's owner by turns.
    """
    logging.getLogger("alembic").setLevel(logging.WARNING)  # it announces each plugin at INFO
    from . import rebuild  # noqa: PLC0415 — see _restore()

    if os.geteuid() != 0:
        msg = f"run it as root: sudo --preserve-env={rebuild.OBJECTS_ENV} …"
        raise click.ClickException(msg)
    return rebuild


@contextmanager
def _reported(what: str, ours: type[Exception]) -> Iterator[None]:
    """One sentence and exit 1 for every failure, whatever raised it."""
    try:
        yield
    except Exception as exc:  # noqa: BLE001 — reported, then exit 1
        error = str(exc) if isinstance(exc, ours) else f"{type(exc).__name__}: {exc}"
        logger.error("%s failed: %s", what, error)  # noqa: TRY400 — one sentence, no traceback
        click.echo(f"{what} failed: {error}", err=True)
        sys.exit(1)


_etc_option = click.option(
    "--etc",
    type=click.Path(path_type=Path),
    default=lambda: config.ETC_DIR,  # looked up when run, so the tests can move it (#389)
    show_default=str(config.ETC_DIR),
    help="Where .env, backup.env and the bucket key are.",
)
_port_option = click.option(
    "--port",
    type=int,
    help="A scratch cluster's port, with --data-dir. Default: the installed one.",
)
_data_dir_option = click.option(
    "--data-dir",
    type=click.Path(path_type=Path),
    help="A scratch data directory, with --port. Default: the installed one.",
)


@ops.command("rebuild-restore")
@click.option("--object", "key", metavar="KEY", help="The dump, by hand. A move names it itself.")
@_port_option
@_data_dir_option
@_etc_option
def rebuild_restore(key: str | None, port: int | None, data_dir: Path | None, etc: Path) -> None:
    """Restore the roles, the database and the data/ files: one command, run as root (#381).

    DROPS the target database first. Refuses while anything is connected to it,
    and, on the installed target, while a unit that uses it is running. The dump
    is the one REBUILD_OBJECTS or --object names, never the latest. Can run again.
    """
    rebuild = _rebuild()
    with _reported("rebuild-restore", rebuild.RebuildError):
        chosen = rebuild.choose_object(key, rebuild.objects_of_the_move())
        installed = rebuild.read_installed(etc)
        target = rebuild.resolve_target(installed, port=port, data_dir=data_dir)
        rebuild.restore(target, key=chosen, client=installed.client(), say=click.echo)
    click.echo("next: rebuild-check")


@ops.command("rebuild-sync")
@_etc_option
def rebuild_sync(etc: Path) -> None:
    """Ship every archived file, however fresh, and fail if one is left behind (#381).

    For a move, once every writer has stopped, before the last backup. Run as root.
    """
    rebuild = _rebuild()
    with _reported("rebuild-sync", rebuild.RebuildError):
        installed = rebuild.read_installed(etc)
        result = rebuild.sync(installed, client=installed.client(), host=socket.gethostname())
    click.echo(f"shipped {result.uploaded} file(s); all {result.verified} are in the archive")
    for name in result.out_of_scope:
        click.echo(f"in no backup: {name}")


@ops.command("rebuild-check")
@click.option("--prefix", metavar="HOST", required=True, help="Whose archive the files came from.")
@_port_option
@_data_dir_option
@_etc_option
def rebuild_check(prefix: str, port: int | None, data_dir: Path | None, etc: Path) -> None:
    """Exit 0 when a restored host is sound: roles, ownership, schema, tables, files (#381).

    Reads only, and stays true once the host has written more. Run as root, for
    the bucket key.
    """
    rebuild = _rebuild()
    with _reported("rebuild-check", rebuild.RebuildError):
        installed = rebuild.read_installed(etc)
        target = rebuild.resolve_target(installed, port=port, data_dir=data_dir)
        problems = rebuild.check(target, client=installed.client(), prefix=prefix)
    for problem in problems:
        click.echo(problem, err=True)
    if problems:
        sys.exit(1)
    click.echo(f"sound: {target.database} on port {target.port}, files in {target.data_dir}")


# ---------------------------------------------------------------------------
# Top-level aliases — backward compatibility with systemd wslcb-licensing-tracker-task@%i
# ---------------------------------------------------------------------------
# The systemd template unit passes %i (instance name) as a single CLI
# argument, e.g. wslcb-licensing-tracker-task@scrape → ``cli scrape``.  These aliases keep
# flat invocations working alongside the grouped form.

_ALIASES = [
    (scrape, "scrape"),
    (import_relayed, "import-relayed"),
    (backfill_snapshots, "backfill-snapshots"),
    (backfill_diffs, "backfill-diffs"),
    (backfill_addresses, "backfill-addresses"),
    (renew_addresses, "renew-addresses"),
    (refresh_addresses, "refresh-addresses"),
    (check, "check"),
    (rebuild_links, "rebuild-links"),
    (cleanup_redundant, "cleanup-redundant"),
    (reprocess_endorsements, "reprocess-endorsements"),
    (reprocess_entities, "reprocess-entities"),
    (classify_entities, "classify-entities"),
    (compress_stragglers, "compress-stragglers"),
]
for _cmd, _name in _ALIASES:
    _alias = click.Command(
        _name,
        callback=_cmd.callback,
        params=list(_cmd.params),
        help=_cmd.help,
        hidden=True,
    )
    main.add_command(_alias)


if __name__ == "__main__":
    main()
