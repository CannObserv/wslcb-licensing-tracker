"""The repo's half of the a11y tiers (#306): pages, live server, floors.

The copied files beside this one (``a11y_html.py``, ``axe_check.py``,
``test_a11y_*.py``) are the ensuring-accessibility skill's and stay unedited;
they read only these fixtures. ``docs/ACCESSIBILITY.md`` says what each tier
holds and where it runs.

The render and browser tiers read one live uvicorn over a scratch database
that ``seed.py`` fills. Both are package-scoped, so they are gone before the
rest of the suite runs. The server's environment is built here from nothing:
no Jev, address-validator or production setting can reach it.
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from functools import partial
from pathlib import Path

import pytest

from tests import scratch_db
from wslcb_licensing_tracker.config import (
    ADMIN_DEV_EMAIL_ENV,
    CONTACT_EMAIL_ENV,
    DATA_DIR_ENV,
    DATABASE_URL_ENV,
    ENV_PREFIX,
    TEST_DATABASE_URL_ENV,
)

from . import pages

REPO = Path(__file__).resolve().parents[2]
ADMIN = "admin@example.org"
START_SECONDS = 90  # its migrations loop over the seeded records: 26 s on a busy host

# --- lint tier: test_a11y_static.py ------------------------------------------


@pytest.fixture
def a11y_template_paths():
    return ["templates/"]


@pytest.fixture
def a11y_static_allow():
    """{"<path>:<rule>": "<reason>"}; an entry matching nothing fails as stale."""
    return {}


# --- render and browser tiers: one seeded live server ------------------------


@pytest.fixture(scope="package")
def a11y_env():
    """The server's environment over a fresh scratch database; the ids it holds."""
    url = os.environ.get(TEST_DATABASE_URL_ENV)
    if not url:
        pytest.skip(f"{TEST_DATABASE_URL_ENV} not set — the pages need PostgreSQL")
    run = partial(scratch_db.psql, scratch_db.libpq(url))
    name = scratch_db.name(kind="a11y")
    scratch_db.sweep(run)
    scratch_db.drop(run, name)
    run(f"CREATE DATABASE {name}")
    try:
        with tempfile.TemporaryDirectory(prefix="wslcb-a11y-") as data_dir:
            env = {k: v for k, v in os.environ.items() if not k.startswith(ENV_PREFIX)}
            env |= {
                DATABASE_URL_ENV: scratch_db.with_database(url, name),
                DATA_DIR_ENV: data_dir,
                ADMIN_DEV_EMAIL_ENV: ADMIN,
                CONTACT_EMAIL_ENV: "tests@example.org",
            }
            seeded = subprocess.run(  # noqa: S603 - our own module
                [sys.executable, "-m", "tests.a11y.seed"],
                cwd=REPO,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert seeded.returncode == 0, f"seed.py failed:\n{seeded.stderr[-4000:]}"
            yield env, json.loads(seeded.stdout.splitlines()[-1])
    finally:
        scratch_db.drop(run, name)


@pytest.fixture(scope="package")
def a11y_base_url(a11y_env):
    """A live uvicorn on a free port, stopped before its database is dropped."""
    env, _ = a11y_env
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    argv = [sys.executable, "-m", "uvicorn", "wslcb_licensing_tracker.app:app"]
    argv += ["--port", str(port), "--log-level", "warning"]
    argv += ["--log-config", "src/wslcb_licensing_tracker/log_config.json"]
    url = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryFile("w+") as log:
        server = subprocess.Popen(argv, cwd=REPO, env=env, stdout=log, stderr=log)  # noqa: S603
        try:
            deadline = time.monotonic() + START_SECONDS
            while not _answers(url):
                if server.poll() is not None or time.monotonic() > deadline:
                    log.seek(0)
                    pytest.fail(f"the live server never answered at {url}:\n{log.read()[-4000:]}")
                time.sleep(0.1)
            yield url
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:  # mid-migration: don't hide why it failed
                server.kill()
                server.wait()


def _answers(url: str) -> bool:
    try:
        urllib.request.urlopen(url, timeout=1).close()  # noqa: S310 - our own server
    except urllib.error.HTTPError:
        return True  # any HTTP answer means it is up
    except OSError:
        return False
    return True


@pytest.fixture
def a11y_urls(request, a11y_env):
    """Every page, and for the render tier the htmx fragments too."""
    _, ids = a11y_env
    fragments = request.path.name == "test_a11y_render.py"
    return [u.format_map(ids) for u in pages.urls(fragments=fragments)]


@pytest.fixture
def a11y_request(a11y_base_url):
    """path -> (status, html), with no redirect followed."""

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_args):
            return None

    opener = urllib.request.build_opener(NoRedirect)

    def get(path):
        try:
            with opener.open(a11y_base_url + path, timeout=30) as response:
                return response.status, response.read().decode()
        except urllib.error.HTTPError as e:
            with e:
                return e.code, e.read().decode()

    return get


@pytest.fixture
def a11y_min_controls():
    """Fewer controls than this across every page fails as a vacuous sweep."""
    return 1160


# --- browser tier: test_a11y_axe.py ------------------------------------------


@pytest.fixture
def a11y_axe_tags():
    """`python3 tests/a11y/axe_check.py --tags "WCAG 2.2 AA"`."""
    return ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa", "best-practice"]


@pytest.fixture
def a11y_prepare_page():
    """Nothing to do: the server signs every request in as ``ADMIN``."""
    return lambda _page: None


@pytest.fixture
def a11y_themes():
    """One theme: no page repaints for a dark OS, and nothing toggles one."""
    return {}


@pytest.fixture
def a11y_min_pages():
    """Sweeping fewer pages than this fails as vacuous."""
    return 35


# --- CLI tier: test_a11y_cli.py ----------------------------------------------


@pytest.fixture
def a11y_cli_commands():
    """{name: argv} for commands outside [project.scripts] that answer --help."""
    return {}


@pytest.fixture
def a11y_cli_skip():
    """{script name: reason} for [project.scripts] entries not to run."""
    return {}
