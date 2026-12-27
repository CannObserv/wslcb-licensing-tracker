"""Fill an empty database with one of each thing the pages show (#306).

Run by ``conftest.py`` in its own process, with the live server's environment::

    python -m tests.a11y.seed      # prints {"linked": 1, "entity": 7, …} for pages.py

It goes through the app's own ingest and review functions, so the pages show
what production's would: every section and badge, an outcome link, an archived
source, a linked and a split entity, each review tab, two pages of audit log.
A state no row here produces is a state the sweep doesn't see.
"""

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import func, insert, literal, select
from sqlalchemy.ext.asyncio import AsyncConnection

from wslcb_licensing_tracker import alias_review, classification_review, split_review
from wslcb_licensing_tracker.admin_audit import log_action
from wslcb_licensing_tracker.config import ADMIN_DEV_EMAIL_ENV
from wslcb_licensing_tracker.db import SOURCE_TYPE_LIVE_SCRAPE
from wslcb_licensing_tracker.engine import create_engine_from_env
from wslcb_licensing_tracker.models import (
    admin_users,
    endorsement_aliases,
    entities,
    entity_classifications,
    license_endorsements,
    license_records,
    record_sources,
    sources,
)
from wslcb_licensing_tracker.schema import init_db
from wslcb_licensing_tracker.scraper import fail_log, ingest_page, start_log
from wslcb_licensing_tracker.substances import add_substance, set_substance_endorsements

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
NEW = "STATEWIDE NEW LICENSE APPLICATIONS"
APPROVED = "STATEWIDE RECENTLY APPROVED LICENSES"
MODEL = "jev-1.14.0"
COUPLE = "JASON AND WENDI MINAMI"
FILLER = 60  # over one 50-row page of records, entities and audit log
PAGER = 5000  # 100 pages of records, for a pager with three-digit numbers (#335)
WIDE = "SNOQUALMIE-SKYKOMISH DISTRIBUTORS LLC"  # with its badges, wider than a phone


def _table(header: str, *rows: dict[str, str]) -> str:
    cells = "".join(f"<tr><td>{k}:</td><td>{v}</td></tr>" for row in rows for k, v in row.items())
    return f'<table><tr><th colspan="2">{header}</th></tr>{cells}</table>'


def _application(
    licence: str,
    name: str,
    applicants: str,
    date: str = "6/14/2025",
    kind: str = "NEW APPLICATION",
) -> dict:
    return {
        "Notification Date": date,
        "Business Name": name,
        "Business Location": "1 TEST ST, YAKIMA, WA 98901",
        "Applicant(s)": f"{name}; {applicants}",
        "License Type": "GROCERY STORE - BEER/WINE",
        "Application Type": kind,
        "License Number": licence,
        "Contact Phone": "(509) 555-0100",
    }


def _page() -> str:
    """The three fixture pages, plus rows for the states they leave out."""
    fixtures = [
        (FIXTURES / f"{name}.html").read_text(encoding="utf-8")
        for name in ("full_snapshot", "assumption_record", "change_of_location")
    ]
    recent = datetime.now(UTC) - timedelta(days=30)
    extra = [
        _application(
            "500001", "LODGE HALL LLC", f"{COUPLE}; LODGE HOLDINGS LLC; GROVE PARTNERS LLC"
        ),
        _application("500002", "LODGE HALL INC", "TERRY AND ROBIN EXAMPLE; LODGE HOLDINGS INC"),
        _application("500003", "GROVE CAFE", "GROVE PARTNERS INC; NIMBUS SOMETHING LLC"),
        _application("500004", "WIDE CAFE", WIDE),
        # An outcome badge each (#348): still pending, and closed by full_snapshot's discontinuance.
        _application("500005", "PENDING CAFE", "DANA WAITING", f"{recent:%m/%d/%Y}", "RENEWAL"),
        _application("300100", "CLOSED SHOP INC.", "ERIN CLOSED", "6/5/2025", "DISC. LIQUOR SALES"),
        *(
            _application(f"6{i:05d}", f"FILLER {i:02d} LLC", f"PERSON {chr(65 + i % 26)} FILLER{i}")
            for i in range(FILLER)
        ),
    ]
    approval = {
        "Approved Date": "7/20/2025",
        "Business Name": "ACME CANNABIS CO",
        "Business Location": "123 MAIN ST, SEATTLE, WA 98101",
        "License Type": "CANNABIS RETAILER",
        "Application Type": "NEW APPLICATION",
        "License Number": "078001",
        "Contact Phone": "(206) 555-0100",
    }
    body = "\n".join([*fixtures, _table(NEW, *extra), _table(APPROVED, approval)])
    return f"<html><body>{body}</body></html>"


async def _entity(conn: AsyncConnection, name: str) -> int:
    return (await conn.execute(select(entities.c.id).where(entities.c.name == name))).scalar_one()


async def _review_states(conn: AsyncConnection, admin: str) -> dict[str, int]:
    """One entity per admin panel state, and what each tab of the queue lists.

    A record's first applicant repeats its business name and isn't an entity, so
    every name here is one of the others.
    """
    split = await _entity(conn, COUPLE)
    await split_review.set_split(
        conn, split, ["JASON MINAMI", "WENDI MINAMI"], admin_email=admin, note="one couple"
    )
    variant = await _entity(conn, "LODGE HOLDINGS INC")
    canonical = await _entity(conn, "LODGE HOLDINGS LLC")
    link = {"scope_license": None, "note": "same owner", "admin_email": admin}
    await alias_review.link(conn, variant, canonical, **link)
    other = await _entity(conn, "JOHN DOE")
    await alias_review.dismiss(conn, other, await _entity(conn, "JANE SMITH"), **link)
    rows = [
        ("JOHN DOE", "person", None, 0.95),
        ("CAROL NEWBY", "organization", "business", 0.41),
        ("NIMBUS SOMETHING LLC", "organization", "unknown", 0.9),
        ("ALICE OLDEN", "not_a_name", None, 0.8),
        (WIDE, "organization", "business", 0.97),
    ]
    for name, etype, subtype, confidence in rows:
        await conn.execute(
            insert(entity_classifications).values(
                entity_id=await _entity(conn, name),
                source="jev",
                entity_type=etype,
                entity_subtype=subtype,
                confidence=confidence,
                model=MODEL,
            )
        )
    for subtype in ("trust", "business"):  # twice, so the panel has a history
        await classification_review.set_classification(
            conn,
            canonical,
            entity_type="organization",
            entity_subtype=subtype,
            note="checked",
            admin_email=admin,
        )
    for eid in (canonical, other):
        await classification_review.flag_entity(conn, eid, reason="looks wrong", admin_email=admin)
    return {"entity": canonical, "variant": variant, "person": other, "split": split}


async def _long_pager(conn: AsyncConnection) -> None:
    """Enough old records for a hundred pages, sorted after every page of real states.

    Copied in SQL: ingesting them would take longer than the sweep.
    """
    lr = license_records.c
    copied = (lr.location_id, lr.license_type, lr.application_type, lr.scraped_at)
    row = select(
        lr.section_type,
        literal("2000-01-01"),
        func.concat("P", func.generate_series(1, PAGER)),
        literal("PAGER CAFE"),
        *copied,
    ).where(lr.license_number == "600000")
    into = ["section_type", "record_date", "license_number", "business_name"]
    await conn.execute(insert(license_records).from_select([*into, *(c.name for c in copied)], row))


async def _endorsement_states(conn: AsyncConnection) -> int:
    """A substance with an endorsement, an alias, and a near-duplicate to suggest."""
    ids = dict(
        (await conn.execute(select(license_endorsements.c.name, license_endorsements.c.id)))
        .tuples()
        .all()
    )
    for name in ("GROCERY STORE BEER/WINE", "CANNABIS RETAILERS"):
        if name not in ids:
            made = insert(license_endorsements).values(name=name)
            ids[name] = (await conn.execute(made.returning(license_endorsements.c.id))).scalar_one()
    await conn.execute(
        insert(endorsement_aliases).values(
            endorsement_id=ids["CANNABIS RETAILERS"],
            canonical_endorsement_id=ids["CANNABIS RETAILER"],
        )
    )
    substance = await add_substance(conn, "Test substance", 99)
    await set_substance_endorsements(conn, substance, [ids["CANNABIS RETAILER"]])
    return substance


async def seed() -> dict[str, int]:
    """Migrate and fill the database; return the ids the parametrised routes need."""
    admin = os.environ[ADMIN_DEV_EMAIL_ENV]
    engine = create_engine_from_env()
    await init_db(engine)
    try:
        async with engine.connect() as conn:
            await conn.execute(
                insert(admin_users),
                [{"email": e, "created_by": "seed"} for e in (admin, "second@example.org")],
            )
            await fail_log(conn, await start_log(conn), RuntimeError("seeded failure"))
            # The second pass finds the same page and ends `unchanged`; the last
            # row is still running, which is what the dashboard then shows (#330).
            page = _page()  # once: its dates move at midnight, and the passes must match
            for _ in range(2):
                await ingest_page(
                    conn,
                    page,
                    await start_log(conn),
                    source_type=SOURCE_TYPE_LIVE_SCRAPE,
                    captured_at=datetime(2025, 7, 20, tzinfo=UTC),
                )
            await start_log(conn)
            ids = await _review_states(conn, admin)
            ids["substance"] = await _endorsement_states(conn)
            await _long_pager(conn)
            for i in range(FILLER):
                await log_action(conn, admin, "seed.filler", "entity", i, {"n": i})

            async def record(licence: str, section: str = "new_application") -> int:
                return (
                    await conn.execute(
                        select(license_records.c.id).where(
                            (license_records.c.license_number == licence)
                            & (license_records.c.section_type == section)
                        )
                    )
                ).scalar_one()

            ids["linked"] = await record("078001")
            ids["approved"] = await record("078001", "approved")
            ids["assumption"] = await record("415678")
            ids["location"] = await record("080123")
            ids["couple"] = await record("500001")
            ids["source"] = (
                await conn.execute(
                    select(sources.c.id)
                    .join(record_sources, record_sources.c.source_id == sources.c.id)
                    .where(record_sources.c.record_id == ids["linked"])
                )
            ).scalar_one()
            await conn.commit()
    finally:
        await engine.dispose()
    return ids


if __name__ == "__main__":
    print(json.dumps(asyncio.run(seed())))  # noqa: T201 - conftest.py reads it
