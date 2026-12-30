"""Throwaway PostgreSQL clusters, for tests of what belongs to a whole cluster (#381).

``rebuild-restore`` creates roles and drops databases as the superuser. The test
database's role can do neither, and roles are shared by everything on the
cluster, so these tests start a server of their own: ``initdb`` under pytest's
``tmp_path``, run as the current user, gone afterwards (about 0.7 s each).

As on a host: the superuser comes in over the socket without a password, and
``localhost`` asks for one.
"""

import os
import shutil
import socket
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest

DEBIAN_BINDIRS = Path("/usr/lib/postgresql")


def bindir() -> Path:
    """Where ``initdb`` is: Debian's newest, else PATH's. Skips when there's none."""
    found = sorted(
        DEBIAN_BINDIRS.glob("*/bin/initdb"), key=lambda p: int(p.parts[-3].split(".")[0])
    )
    if found:
        return found[-1].parent
    on_path = shutil.which("initdb")
    if on_path is None:
        pytest.skip("no PostgreSQL server binaries (initdb)")
    return Path(on_path).parent


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@dataclass(frozen=True)
class Cluster:
    """One running server."""

    socket_dir: str
    port: int
    log: Path

    def run(self, sql: str, database: str = "postgres") -> str:
        """One statement as the superuser; its stdout."""
        result = subprocess.run(  # noqa: S603 - fixed argv, the tests' own SQL
            [  # noqa: S607
                "psql",
                "--no-psqlrc",
                "-qAt",
                "--set=ON_ERROR_STOP=1",
                f"--host={self.socket_dir}",
                f"--port={self.port}",
                "--username=postgres",
                f"--dbname={database}",
                f"--command={sql}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        return result.stdout.strip()

    @property
    def dump_dsn(self) -> str:
        """The ``wslcb`` database as the superuser, for ``pg_dump``."""
        return f"host={self.socket_dir} port={self.port} user=postgres dbname=wslcb"


@contextmanager
def cluster(root: Path) -> Iterator[Cluster]:
    """A new, empty cluster under ``root``, stopped on the way out."""
    bin_ = bindir()
    data = root / "pgdata"
    port = _free_port()
    # A socket path has a limit of 107 bytes, which tmp_path can pass.
    with tempfile.TemporaryDirectory(prefix="wslcb-pg-") as socket_dir:
        env = {**os.environ, "LC_ALL": "C.UTF-8"}
        subprocess.run(  # noqa: S603
            [
                bin_ / "initdb",
                f"--pgdata={data}",
                "--username=postgres",
                "--auth-local=trust",
                "--auth-host=scram-sha-256",
                "--encoding=UTF8",
                "--locale=C.UTF-8",
                "--no-sync",
            ],
            check=True,
            capture_output=True,
            env=env,
        )
        (data / "postgresql.auto.conf").write_text(
            "listen_addresses = '127.0.0.1'\n"
            f"port = {port}\n"
            f"unix_socket_directories = '{socket_dir}'\n"
            "shared_buffers = '16MB'\n"
            "max_connections = 20\n"
            "fsync = off\n"
        )
        pg_ctl = [bin_ / "pg_ctl", f"--pgdata={data}", "-w"]
        log = root / "postgres.log"
        subprocess.run([*pg_ctl, f"--log={log}", "start"], check=True, capture_output=True, env=env)  # noqa: S603
        try:
            yield Cluster(socket_dir, port, log)
        finally:
            subprocess.run([*pg_ctl, "-m", "immediate", "stop"], check=False, capture_output=True)  # noqa: S603
