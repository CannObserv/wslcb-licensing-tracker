"""``alembic/env.py`` migrates only the database it is told to (#204, #244, #297).

It reads the prefixed ``DATABASE_URL_ENV`` and nothing else. Unset, it refuses:
until #297 it fell back to ``alembic.ini``'s URL, the shared prod ``wslcb``, so a
bare ``uv run alembic`` from any checkout migrated prod. The deploy's migrate
hook passes the URL from ``/etc/wslcb-licensing-tracker/.env`` through the
environment. The pre-#204 ``DATABASE_URL`` is never read.

env.py runs against a stubbed ``alembic.context`` in offline mode, and the
URL it would migrate is what ``context.configure`` receives.
"""

import runpy
from pathlib import Path
from unittest.mock import MagicMock

import alembic
import pytest

from wslcb_licensing_tracker.config import DATABASE_URL_ENV

ENV_PY = Path(__file__).resolve().parent.parent / "alembic" / "env.py"
INI_URL = "postgresql+asyncpg://wslcb:wslcb@localhost/wslcb"
PROD = "postgresql+asyncpg://wslcb:wslcb@localhost/wslcb"
TEST = "postgresql+asyncpg://wslcb:wslcb@localhost/wslcb_test"


def _migrated_url(monkeypatch) -> str:
    context = MagicMock()
    context.config.config_file_name = None
    context.config.get_main_option.return_value = INI_URL
    context.config.attributes = {}
    context.is_offline_mode.return_value = True
    monkeypatch.setattr(alembic, "context", context)
    runpy.run_path(str(ENV_PY))
    return context.configure.call_args.kwargs["url"]


@pytest.fixture
def clean(monkeypatch):
    monkeypatch.delenv(DATABASE_URL_ENV, raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    return monkeypatch


def test_new_name_wins_over_a_leftover_legacy_prod_url(clean):
    clean.setenv(DATABASE_URL_ENV, TEST)
    clean.setenv("DATABASE_URL", PROD)
    assert _migrated_url(clean).endswith("/wslcb_test")


def test_new_name_alone(clean):
    clean.setenv(DATABASE_URL_ENV, TEST)
    assert _migrated_url(clean) == TEST.replace("+asyncpg", "")


def test_legacy_name_alone_is_ignored(clean):
    """#244: only the prefixed name is read, so the old one alone is unset."""
    clean.setenv("DATABASE_URL", TEST)
    with pytest.raises(SystemExit, match=DATABASE_URL_ENV):
        _migrated_url(clean)


def test_unset_refuses_rather_than_fall_back_to_the_ini(clean):
    """#297: the ini's URL is prod; unset never means it."""
    with pytest.raises(SystemExit, match=DATABASE_URL_ENV):
        _migrated_url(clean)


def test_the_ini_names_no_database():
    ini = (ENV_PY.parent.parent / "alembic.ini").read_text()
    assert not [x for x in ini.splitlines() if x.startswith("sqlalchemy.url")]


def test_set_but_empty_never_means_prod(clean):
    """An empty value fails to connect; falling through to the ini would migrate prod.

    The leftover pre-#204 name must not rescue it either (#244).
    """
    clean.setenv(DATABASE_URL_ENV, "")
    clean.setenv("DATABASE_URL", TEST)
    assert _migrated_url(clean) == ""
