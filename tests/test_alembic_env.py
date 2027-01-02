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
import traceback
from pathlib import Path
from unittest.mock import MagicMock

import alembic
import pytest
from sqlalchemy.exc import ArgumentError

from wslcb_licensing_tracker import config as app_config
from wslcb_licensing_tracker.config import DATABASE_URL_ENV

ENV_PY = Path(__file__).resolve().parent.parent / "alembic" / "env.py"
INI_URL = "postgresql+asyncpg://u:pw@localhost/wslcb"
PROD = "postgresql+asyncpg://u:pw@localhost/wslcb"
TEST = "postgresql+asyncpg://u:pw@localhost/wslcb_test"


def _migrated_url(monkeypatch, *, offline: bool = True) -> str:
    context = MagicMock()
    context.config.config_file_name = None
    context.config.get_main_option.return_value = INI_URL
    context.config.attributes = {}
    context.is_offline_mode.return_value = offline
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


def test_unset_refuses_in_a_release_too(clean, tmp_path):
    """#389: the CLI reads the host's env file there; a migration must be told."""
    (tmp_path / "REVISION").write_text("0123456789ab\n")
    (tmp_path / ".env").write_text(f"{DATABASE_URL_ENV}={PROD}\n")
    clean.setattr(app_config, "CODE_ROOT", tmp_path)
    clean.setattr(app_config, "ETC_DIR", tmp_path)
    with pytest.raises(SystemExit, match=DATABASE_URL_ENV):
        _migrated_url(clean)


@pytest.mark.parametrize("offline", [False, True])
def test_a_url_that_doesnt_parse_is_not_printed(clean, offline):
    """An unescaped ``@`` leaves the password's tail where a port goes (#389)."""
    clean.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://u:p@ss:s3cret@localhost/wslcb_test")
    with pytest.raises(ArgumentError, match=DATABASE_URL_ENV) as caught:
        _migrated_url(clean, offline=offline)
    assert "s3cret" not in "".join(traceback.format_exception(caught.value))


def test_the_ini_names_no_database():
    ini = (ENV_PY.parent.parent / "alembic.ini").read_text()
    assert not [x for x in ini.splitlines() if x.startswith("sqlalchemy.url")]


def test_set_but_empty_never_means_prod(clean):
    """An empty value is refused; falling through to the ini would migrate prod.

    The leftover pre-#204 name must not rescue it either (#244).
    """
    clean.setenv(DATABASE_URL_ENV, "")
    clean.setenv("DATABASE_URL", TEST)
    with pytest.raises(ArgumentError, match=DATABASE_URL_ENV):
        _migrated_url(clean)
