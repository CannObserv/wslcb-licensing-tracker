"""Runtime configuration helpers shared across the application.

Central home for environment-variable reads. Every variable the project
consumes carries ``ENV_PREFIX`` and is read through ``env()``. The full set
is documented in ``.env.example`` at the repo root.
"""

import importlib.metadata
import logging
import os
import re
from collections.abc import Mapping
from functools import cache
from pathlib import Path
from typing import overload

logger = logging.getLogger(__name__)


# Prefix for every environment variable the project consumes (#204).
ENV_PREFIX = "CO_WSLCB_LICENSING_TRACKER_"

DATABASE_URL_ENV = f"{ENV_PREFIX}DATABASE_URL"
TEST_DATABASE_URL_ENV = f"{ENV_PREFIX}TEST_DATABASE_URL"
REQUIRE_PG_TESTS_ENV = f"{ENV_PREFIX}REQUIRE_PG_TESTS"
DATA_DIR_ENV = f"{ENV_PREFIX}DATA_DIR"
BUILD_ID_ENV = f"{ENV_PREFIX}BUILD_ID"
ADMIN_DEV_EMAIL_ENV = f"{ENV_PREFIX}ADMIN_DEV_EMAIL"
ADMIN_DEV_USERID_ENV = f"{ENV_PREFIX}ADMIN_DEV_USERID"
ENABLE_ADDRESS_VALIDATION_ENV = f"{ENV_PREFIX}ENABLE_ADDRESS_VALIDATION"
ADDRESS_VALIDATOR_API_KEY_ENV = f"{ENV_PREFIX}ADDRESS_VALIDATOR_API_KEY"
ENABLE_PUBLIC_CSV_EXPORT_ENV = f"{ENV_PREFIX}ENABLE_PUBLIC_CSV_EXPORT"

# The tree this code runs from: a checkout, or a deploy release
# (/srv/wslcb-licensing-tracker/releases/<sha12>, #297). The package is
# installed editable, so this module sits at <root>/src/wslcb_licensing_tracker/.
CODE_ROOT = Path(__file__).resolve().parents[2]
# A release's data lives outside it: releases are read-only and pruned (#297).
RELEASE_DATA_DIR = Path("/var/lib/wslcb-licensing-tracker/data")
# The host's settings. systemd loads them for the units; a shell doesn't.
ETC_DIR = Path("/etc/wslcb-licensing-tracker")


def release_revision(root: Path | None = None) -> str | None:
    """The build the deploy wrote to *root*'s ``REVISION``; None in a checkout."""
    path = (root or CODE_ROOT) / "REVISION"
    try:
        revision = path.read_text().strip()
    except FileNotFoundError:
        return None
    return revision or None


def is_release(root: Path | None = None) -> bool:
    """Whether *root* is a deploy release: the deploy leaves a ``REVISION`` file in it."""
    return ((root or CODE_ROOT) / "REVISION").is_file()


def default_data_dir(root: Path | None = None) -> Path:
    """``DATA_DIR`` when ``DATA_DIR_ENV`` is unset.

    ``RELEASE_DATA_DIR`` in a release, else ``<root>/data`` beside a checkout's code.
    """
    root = root or CODE_ROOT
    return RELEASE_DATA_DIR if is_release(root) else root / "data"


@overload
def env(name: str, default: str, *, environ: Mapping[str, str] = ...) -> str: ...
@overload
def env(name: str, default: None = None, *, environ: Mapping[str, str] = ...) -> str | None: ...
def env(
    name: str, default: str | None = None, *, environ: Mapping[str, str] = os.environ
) -> str | None:
    """Return env var *name* (a prefixed name), else *default*. Read at call time.

    Every project env read goes through here (``tests/test_env_prefix.py``).
    A present but empty value is returned as is, never the default. The
    pre-#204 names are no longer read (#244).
    """
    return environ.get(name, default)


class EnvFileError(Exception):
    """An env file can't be read, or doesn't name what was asked of it."""


def read_env_file(path: Path) -> dict[str, str]:
    """``KEY=VALUE`` lines, one pair of quotes stripped, as ``EnvironmentFile=`` reads them.

    Raises ``EnvFileError``, which names the file and never quotes from it.
    """
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        msg = f"cannot read {path}: {exc.strerror}"
        raise EnvFileError(msg) from exc
    except UnicodeDecodeError:
        msg = f"cannot read {path}: not UTF-8 text"
        raise EnvFileError(msg) from None
    values = {}
    for line in lines:
        key, equals, value = line.strip().partition("=")
        if not equals or key.startswith(("#", ";")):
            continue
        if len(value) > 1 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value
    return values


def installed_database_url() -> str:
    """The database URL in this host's ``ETC_DIR/.env``, and nothing else from it (#389).

    The file also holds service keys and check-in settings: loaded, they would
    have a command run by hand call out. Raises ``EnvFileError``.
    """
    path = ETC_DIR / ".env"
    url = env(DATABASE_URL_ENV, environ=read_env_file(path))
    if not url:
        msg = f"{path} doesn't name it"
        raise EnvFileError(msg)
    return url


@cache
def get_build_id() -> str:
    """Return the build: the release's ``REVISION``, else ``BUILD_ID_ENV``.

    Used for static-asset cache busting and reported by ``/api/v1/health``,
    where the deploy verifies it (#297): in a release, ``REVISION`` wins over
    any env value, which could be stale. Falls back to ``"dev"`` (with a
    one-time warning) when neither is set — cache busting is then disabled,
    which is fine everywhere except production. Memoized so every caller sees
    the same value for the process lifetime.
    """
    build_id = release_revision() or env(BUILD_ID_ENV)
    if not build_id:
        logger.warning("%s not set; static asset cache-busting disabled", BUILD_ID_ENV)
        return "dev"
    return build_id


def is_csv_export_public() -> bool:
    """Whether anyone may export CSV: ``1``/``true``/``yes``. Off, only admins may (#377).

    Read at call time. ``admin_auth.can_export_csv`` is what a route asks.
    """
    return env(ENABLE_PUBLIC_CSV_EXPORT_ENV, "").strip().lower() in ("1", "true", "yes")


# TypeSafe Jev list price, for spend reporting (#205).
JEV_USD_PER_MILLION_INPUT_TOKENS = 0.042

_JEV_CONFIDENCE_THRESHOLD_ENV = f"{ENV_PREFIX}JEV_CONFIDENCE_THRESHOLD"
_JEV_CONFIDENCE_THRESHOLD_DEFAULT = 0.7


def jev_confidence_threshold() -> float:
    """Return the minimum Jev confidence that wins classification resolution.

    Read at call time (not memoized): a change takes effect at the next
    re-resolve.  Unset gives 0.7; a non-numeric value, or one outside
    ``[0, 1]``, logs a WARNING and gives 0.7.
    """
    raw = env(_JEV_CONFIDENCE_THRESHOLD_ENV)
    if raw is None or not raw.strip():
        return _JEV_CONFIDENCE_THRESHOLD_DEFAULT
    try:
        value = float(raw)
    except ValueError:
        value = None
    if value is None or not 0.0 <= value <= 1.0:
        logger.warning(
            "%s=%r is not a number in [0, 1]; using %s",
            _JEV_CONFIDENCE_THRESHOLD_ENV,
            raw,
            _JEV_CONFIDENCE_THRESHOLD_DEFAULT,
        )
        return _JEV_CONFIDENCE_THRESHOLD_DEFAULT
    return value


# -- Outbound identity (#243) ----------------------------------------------
# Every outbound HTTP client says who we are: WSLCB's WAF flagged the bare
# ``python-httpx`` User-Agent (#198).

CONTACT_EMAIL_ENV = f"{ENV_PREFIX}CONTACT_EMAIL"
PROJECT_URL = "https://github.com/CannObserv/wslcb-licensing-tracker"
_PRODUCT = "CannObserv-wslcb-licensing-tracker"

_LOCAL_ATOM = r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+"
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
#: Syntax only, no DNS or deliverability check. Conservative on purpose: it
#: cannot admit ``(``, ``)``, ``\``, whitespace or control characters, any of
#: which would break the User-Agent comment the address sits in (RFC 9110
#: §5.6.5).
_EMAIL = re.compile(rf"{_LOCAL_ATOM}(?:\.{_LOCAL_ATOM})*@{_LABEL}(?:\.{_LABEL})*\.[A-Za-z]{{2,}}")


class ContactEmailError(ValueError):
    """The contact email for the User-Agent is unset or malformed."""


def contact_email(environ: Mapping[str, str] = os.environ) -> str:
    """Return the validated contact email from ``CONTACT_EMAIL_ENV``.

    Read at call time. Raises ``ContactEmailError`` naming the variable when
    it is unset, empty, or not a syntactically valid address.
    """
    raw = env(CONTACT_EMAIL_ENV, environ=environ)
    if raw is None or not raw.strip():
        msg = f"{CONTACT_EMAIL_ENV} is not set; outbound requests identify us by it"
        raise ContactEmailError(msg)
    email = raw.strip()
    if not _EMAIL.fullmatch(email):
        msg = f"{CONTACT_EMAIL_ENV}={email!r} is not a valid email address"
        raise ContactEmailError(msg)
    return email


@cache
def _version() -> str:
    return importlib.metadata.version("wslcb-licensing-tracker")


def user_agent(environ: Mapping[str, str] = os.environ) -> str:
    """The User-Agent every outbound client sends; raises ``ContactEmailError``.

    For the clients whose requests must identify us (WSLCB, the address
    validator, Jev): a missing or malformed contact fails the call.
    """
    return f"{_PRODUCT}/{_version()} (+{PROJECT_URL}; {contact_email(environ)})"


def user_agent_or_fallback(environ: Mapping[str, str] = os.environ) -> str:
    """``user_agent()``, or the same string without the contact, logging an ERROR.

    For the paths that must not fail over it: the co-status check-in (a config
    slip must not silence the alert reporting it) and GCS backup/restore.
    """
    try:
        return user_agent(environ)
    except ContactEmailError as exc:
        logger.error("%s; sending the User-Agent without a contact", exc)  # noqa: TRY400 — no traceback to add
        return f"{_PRODUCT}/{_version()} (+{PROJECT_URL})"
