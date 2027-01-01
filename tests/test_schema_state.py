"""Tests for schema_state.py: the deploy's migrate probe (#297 decision 9).

Exit codes are the contract ``scripts/deploy_hooks.sh`` reads: 0 current or
ahead, 3 behind or unmigrated, 2 anything else, never 1.
"""

import pytest
from alembic.script import ScriptDirectory

from wslcb_licensing_tracker import schema_state
from wslcb_licensing_tracker.config import DATABASE_URL_ENV
from wslcb_licensing_tracker.schema_state import (
    EXIT_BEHIND,
    EXIT_ERROR,
    EXIT_OK,
    SchemaState,
    classify,
    code_head,
)

KNOWN = frozenset({"r1", "r2", "r3"})


class TestClassify:
    def test_no_version_table_is_unmigrated(self):
        assert classify(None, head="r3", known=KNOWN) is SchemaState.UNMIGRATED

    def test_at_head_is_current(self):
        assert classify("r3", head="r3", known=KNOWN) is SchemaState.CURRENT

    def test_a_known_older_revision_is_behind(self):
        assert classify("r1", head="r3", known=KNOWN) is SchemaState.BEHIND

    def test_an_unknown_revision_is_ahead(self):
        """A rollback past a migration: the code has never seen the database's head."""
        assert classify("r9", head="r3", known=KNOWN) is SchemaState.AHEAD

    @pytest.mark.parametrize(
        ("state", "serves"),
        [
            (SchemaState.CURRENT, True),
            (SchemaState.AHEAD, True),
            (SchemaState.BEHIND, False),
            (SchemaState.UNMIGRATED, False),
        ],
    )
    def test_ahead_serves_by_the_expand_only_rule(self, state, serves):
        assert state.can_serve is serves


class TestCodeHead:
    def test_the_repo_has_one_head(self):
        script = ScriptDirectory(str(schema_state.ROOT / "alembic"))
        assert code_head(script)

    def test_two_heads_raise(self):
        class Two:
            def get_heads(self):
                return ["b", "a"]

        with pytest.raises(RuntimeError, match=r"\['a', 'b'\]"):
            code_head(Two())


class TestMain:
    def test_an_unset_url_is_an_error_never_prod(self, monkeypatch, capsys):
        monkeypatch.delenv(DATABASE_URL_ENV, raising=False)
        assert schema_state.main(["--expect-database", "wslcb"]) == EXIT_ERROR
        assert DATABASE_URL_ENV in capsys.readouterr().err

    @pytest.mark.parametrize(
        ("state", "code"),
        [
            (SchemaState.CURRENT, EXIT_OK),
            (SchemaState.AHEAD, EXIT_OK),
            (SchemaState.BEHIND, EXIT_BEHIND),
            (SchemaState.UNMIGRATED, EXIT_BEHIND),
        ],
    )
    def test_the_exit_code_follows_the_state(self, monkeypatch, capsys, state, code):
        monkeypatch.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://u:pw@localhost/wslcb")

        async def probe(url, expect):
            return state, "r1", "r3"

        monkeypatch.setattr(schema_state, "probe", probe)
        assert schema_state.main([]) == code
        out = capsys.readouterr().out
        assert out.startswith(f"{state.value} ")
        assert "pw" not in out

    def test_a_failed_probe_is_exit_2_named_on_stderr(self, monkeypatch, capsys):
        monkeypatch.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://u:pw@localhost/wslcb")

        async def probe(url, expect):
            msg = "connection refused"
            raise OSError(msg)

        monkeypatch.setattr(schema_state, "probe", probe)
        assert schema_state.main([]) == EXIT_ERROR
        assert "connection refused" in capsys.readouterr().err

    def test_a_url_that_doesnt_parse_is_not_printed(self, monkeypatch, capsys):
        """An unescaped ``@`` leaves the password's tail where a port goes (#389)."""
        monkeypatch.setenv(DATABASE_URL_ENV, "postgresql+asyncpg://u:p@ss:s3cret@localhost/wslcb")
        assert schema_state.main([]) == EXIT_ERROR
        out, err = capsys.readouterr()
        assert DATABASE_URL_ENV in err
        assert "s3cret" not in out + err


class TestAgainstTheTestDatabase:
    """The probe on a real database: the test DB, migrated to head by pg_engine."""

    async def test_the_test_database_is_current(self, pg_engine, pg_url):
        state, rev, head = await schema_state.probe(pg_url, "wslcb_test")
        assert state is SchemaState.CURRENT
        assert rev == head

    async def test_another_database_name_is_refused_before_any_read(self, pg_engine, pg_url):
        """--expect-database wslcb against wslcb_test: the deploy's assertion (decision 9)."""
        with pytest.raises(RuntimeError, match="is wslcb_test, not wslcb"):
            await schema_state.probe(pg_url, "wslcb")
