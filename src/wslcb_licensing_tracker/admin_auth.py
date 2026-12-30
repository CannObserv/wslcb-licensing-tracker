"""Admin authentication middleware for the WSLCB Licensing Tracker.

Leverages exe.dev proxy headers (``X-ExeDev-Email``, ``X-ExeDev-UserID``) for
authentication.  Falls back to ``ADMIN_DEV_EMAIL_ENV`` / ``ADMIN_DEV_USERID_ENV`` env
vars when the headers are absent (local development only).  Production deploys
always have the proxy headers present.

Public API
----------
- :func:`require_admin` — FastAPI dependency that enforces admin access.
- :func:`get_current_user` — non-enforcing version for conditional UI.
- :func:`can_export_csv` — whether this caller may export CSV (#377).
- :class:`AdminRedirectException` — raised by :func:`require_admin` when no
  credentials are present; handled by the app-level exception handler.
"""

import logging

from fastapi import HTTPException, Request
from sqlalchemy import text

from .config import ADMIN_DEV_EMAIL_ENV, ADMIN_DEV_USERID_ENV, env, is_csv_export_public
from .engine import get_db

logger = logging.getLogger(__name__)


class AdminRedirectException(Exception):  # noqa: N818
    """Raised by :func:`require_admin` to trigger a login redirect.

    Caught by the app-level exception handler registered in ``app.py``.
    """

    def __init__(self, location: str) -> None:
        """Store the redirect location URL."""
        self.location = location


def _extract_user(request: Request) -> tuple[str | None, str | None]:
    """Return ``(email, user_id)`` from proxy headers or env-var fallback.

    The ``ADMIN_DEV_EMAIL_ENV`` fallback is honored only for requests that did
    not transit the exe.dev proxy (no ``X-Forwarded-Proto`` header), i.e.
    direct hits on uvicorn during local development.  Unauthenticated
    requests to a public proxy carry ``X-Forwarded-*`` but no
    ``X-ExeDev-*`` headers — a leaked ``ADMIN_DEV_EMAIL_ENV`` in the
    production environment must not turn those visitors into admins.
    """
    email = request.headers.get("X-ExeDev-Email")
    user_id = request.headers.get("X-ExeDev-UserID")
    if not email and "X-Forwarded-Proto" not in request.headers:
        email = env(ADMIN_DEV_EMAIL_ENV)
        user_id = env(ADMIN_DEV_USERID_ENV, "dev")
        if email:
            logger.warning(
                "Authenticating via %s fallback as %s (request did not transit the exe.dev proxy)",
                ADMIN_DEV_EMAIL_ENV,
                email,
            )
    return email, user_id


async def _lookup_admin(request: Request, email: str) -> dict | None:
    """Return the admin row for *email* (case-insensitive), or ``None``."""
    async with get_db(request.app.state.engine) as conn:
        result = await conn.execute(
            text("SELECT id, email, role FROM admin_users WHERE lower(email) = lower(:email)"),
            {"email": email},
        )
        row = result.fetchone()
    if row is None:
        return None
    return {"id": row[0], "email": row[1], "role": row[2]}


async def get_current_user(request: Request) -> dict | None:
    """Return the admin dict for the current request, or ``None``.

    Caches the result on ``request.state`` so repeated calls within a single
    request (e.g. from :func:`require_admin` and the ``_tpl`` helper) share
    one DB lookup.

    Never raises or redirects — safe to use for conditional UI rendering.
    """
    if hasattr(request.state, "current_user"):
        return request.state.current_user

    email, user_id = _extract_user(request)
    if not email:
        request.state.current_user = None
        return None

    admin = await _lookup_admin(request, email)
    if admin:
        admin["user_id"] = user_id

    request.state.current_user = admin
    return admin


async def can_export_csv(request: Request) -> bool:
    """Whether this caller may export CSV: an admin always, others while it is public (#377).

    Decides both the endpoint and the link to it, so the two can't disagree.
    """
    return is_csv_export_public() or await get_current_user(request) is not None


async def require_admin(request: Request) -> dict:
    """FastAPI dependency that enforces admin access.

    Delegates to :func:`get_current_user` so the DB lookup is shared with the
    navbar render within the same request.

    Returns the admin dict ``{id, email, role, user_id}`` on success.
    Raises :class:`AdminRedirectException` if no credentials are present.
    Raises HTTP 403 if credentials are present but not in ``admin_users``.
    """
    email, _ = _extract_user(request)
    if not email:
        redirect_path = str(request.url.path)
        if request.url.query:
            redirect_path += f"?{request.url.query}"
        login_url = f"/__exe.dev/login?redirect={redirect_path}"
        raise AdminRedirectException(login_url)

    admin = await get_current_user(request)
    if admin is None:
        logger.warning("Admin access denied for email: %s", email)
        raise HTTPException(status_code=403, detail="Forbidden")
    return admin
