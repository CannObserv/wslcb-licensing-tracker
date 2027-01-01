"""Tests for runtime configuration helpers (config.py)."""

import importlib.metadata
import logging

import pytest

from wslcb_licensing_tracker import config
from wslcb_licensing_tracker.config import (
    BUILD_ID_ENV,
    ENV_PREFIX,
    JEV_USD_PER_MILLION_INPUT_TOKENS,
    env,
    get_build_id,
    jev_confidence_threshold,
)


class TestGetBuildId:
    @pytest.fixture(autouse=True)
    def _checkout(self, monkeypatch, tmp_path):
        """A code root with no REVISION: a checkout, not a release."""
        monkeypatch.setattr(config, "CODE_ROOT", tmp_path)
        self.root = tmp_path

    def setup_method(self):
        get_build_id.cache_clear()

    def teardown_method(self):
        get_build_id.cache_clear()

    def test_a_release_reports_its_revision_over_the_env(self, monkeypatch):
        """The deploy writes REVISION last and verifies the build it reports (#297)."""
        (self.root / "REVISION").write_text("0123456789ab\n")
        monkeypatch.setenv(BUILD_ID_ENV, "stale1")
        assert get_build_id() == "0123456789ab"

    def test_an_empty_revision_falls_back_to_the_env(self, monkeypatch):
        (self.root / "REVISION").write_text("\n")
        monkeypatch.setenv(BUILD_ID_ENV, "abc1234")
        assert get_build_id() == "abc1234"

    def test_returns_env_value(self, monkeypatch):
        monkeypatch.setenv(BUILD_ID_ENV, "abc1234")
        assert get_build_id() == "abc1234"

    def test_defaults_to_dev_and_warns_when_unset(self, monkeypatch, caplog):
        monkeypatch.delenv(BUILD_ID_ENV, raising=False)
        with caplog.at_level(logging.WARNING):
            assert get_build_id() == "dev"
        assert any(BUILD_ID_ENV in r.message for r in caplog.records)

    def test_empty_string_treated_as_unset(self, monkeypatch):
        monkeypatch.setenv(BUILD_ID_ENV, "")
        assert get_build_id() == "dev"

    def test_memoized_single_warning(self, monkeypatch, caplog):
        monkeypatch.delenv(BUILD_ID_ENV, raising=False)
        with caplog.at_level(logging.WARNING):
            get_build_id()
            get_build_id()
        warnings = [r for r in caplog.records if BUILD_ID_ENV in r.message]
        assert len(warnings) == 1


class TestDefaultDataDir:
    """Unset ``DATA_DIR_ENV``: a release's data lives outside it, a checkout's beside it (#297)."""

    def test_a_checkout_keeps_data_beside_the_code(self, tmp_path):
        assert config.default_data_dir(tmp_path) == tmp_path / "data"

    def test_a_release_uses_var_lib(self, tmp_path):
        (tmp_path / "REVISION").write_text("0123456789ab\n")
        assert config.default_data_dir(tmp_path) == config.RELEASE_DATA_DIR

    def test_a_release_is_a_tree_with_a_revision_file(self, tmp_path):
        """An empty one counts: data and database (#319) must agree on what a release is."""
        assert not config.is_release(tmp_path)
        (tmp_path / "REVISION").touch()
        assert config.is_release(tmp_path)
        assert config.default_data_dir(tmp_path) == config.RELEASE_DATA_DIR

    def test_this_tree_is_not_a_release(self):
        assert not config.is_release()

    def test_the_release_default_is_outside_srv(self):
        assert str(config.RELEASE_DATA_DIR) == "/var/lib/wslcb-licensing-tracker/data"

    def test_the_code_root_holds_the_package_source(self):
        assert (config.CODE_ROOT / "src" / "wslcb_licensing_tracker" / "config.py").is_file()


class TestEnvFile:
    """``read_env_file`` reads what systemd's ``EnvironmentFile=`` does (#381, #389)."""

    def test_reads_values_and_strips_one_pair_of_quotes(self, tmp_path):
        path = tmp_path / ".env"
        path.write_text("# a comment\n; another\n\nA=1\nB=\"two words\"\nC='x=y'\nD=\nA=2\nnoise\n")
        assert config.read_env_file(path) == {"A": "2", "B": "two words", "C": "x=y", "D": ""}

    def test_a_missing_file_is_named(self, tmp_path):
        with pytest.raises(config.EnvFileError, match=r"cannot read .*/absent: No such file"):
            config.read_env_file(tmp_path / "absent")

    def test_a_file_that_isnt_text_is_named_and_not_quoted(self, tmp_path):
        path = tmp_path / ".env"
        path.write_bytes(b"A=s3cret\xff\n")
        with pytest.raises(config.EnvFileError, match="not UTF-8") as caught:
            config.read_env_file(path)
        assert "s3cret" not in str(caught.value)

    def test_the_suite_never_opens_the_hosts_own(self):
        """This host's holds production's password, and ``exedev`` can read it."""
        assert not config.ETC_DIR.exists()


class TestEnv:
    """``config.env()`` reads only the prefixed name; the #204 fallback is gone (#244)."""

    NEW = f"{ENV_PREFIX}DATABASE_URL"
    OLD = "DATABASE_URL"

    def test_new_name(self):
        assert env(self.NEW, environ={self.NEW: "n"}) == "n"

    def test_a_legacy_only_env_gives_the_default_and_no_warning(self, caplog):
        with caplog.at_level(logging.DEBUG):
            assert env(self.NEW, environ={self.OLD: "o"}) is None
            assert env(self.NEW, "d", environ={self.OLD: "o"}) == "d"
        assert caplog.records == []

    def test_a_wslcb_legacy_name_is_ignored_too(self, caplog):
        name = f"{ENV_PREFIX}BACKUP_BUCKET"
        with caplog.at_level(logging.DEBUG):
            assert env(name, environ={"WSLCB_BACKUP_BUCKET": "b"}) is None
        assert caplog.records == []

    def test_a_leftover_legacy_name_beside_the_new_one_is_silent(self, caplog):
        with caplog.at_level(logging.DEBUG):
            assert env(self.NEW, environ={self.NEW: "n", self.OLD: "o"}) == "n"
        assert caplog.records == []

    def test_a_present_but_empty_new_name_is_returned_as_is(self):
        assert env(self.NEW, environ={self.NEW: ""}) == ""
        assert env(self.NEW, "d", environ={self.NEW: ""}) == ""

    def test_default_when_unset(self):
        assert env(self.NEW, environ={}) is None
        assert env(self.NEW, "d", environ={}) == "d"

    def test_reads_os_environ_by_default(self, monkeypatch):
        monkeypatch.delenv(self.NEW, raising=False)
        monkeypatch.setenv(self.OLD, "from-os")
        assert env(self.NEW) is None
        monkeypatch.setenv(self.NEW, "new")
        assert env(self.NEW) == "new"

    def test_no_legacy_map_or_warned_set_remains(self):
        assert [n for n in dir(config) if "LEGACY" in n.upper() or "DEPRECAT" in n.upper()] == []


class TestJevConfidenceThreshold:
    ENV = "CO_WSLCB_LICENSING_TRACKER_JEV_CONFIDENCE_THRESHOLD"

    def test_env_prefix(self):
        assert ENV_PREFIX == "CO_WSLCB_LICENSING_TRACKER_"
        assert self.ENV == ENV_PREFIX + "JEV_CONFIDENCE_THRESHOLD"

    def test_default_when_unset(self, monkeypatch):
        monkeypatch.delenv(self.ENV, raising=False)
        assert jev_confidence_threshold() == 0.7

    def test_valid_value_read_at_call_time(self, monkeypatch):
        monkeypatch.setenv(self.ENV, "0.85")
        assert jev_confidence_threshold() == 0.85
        monkeypatch.setenv(self.ENV, "1")
        assert jev_confidence_threshold() == 1.0

    def test_invalid_values_fall_back_with_warning(self, monkeypatch, caplog):
        for bad in ("abc", "1.5", "-0.1", "nan"):
            monkeypatch.setenv(self.ENV, bad)
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                assert jev_confidence_threshold() == 0.7
            assert any(self.ENV in r.message for r in caplog.records), bad

    def test_price_constant(self):
        assert JEV_USD_PER_MILLION_INPUT_TOKENS == 0.042


# ── contact email + User-Agent (#243) ────────────────────────────────

_EMAIL_ENV = f"{ENV_PREFIX}CONTACT_EMAIL"
_VERSION = importlib.metadata.version("wslcb-licensing-tracker")
_URL = "https://github.com/CannObserv/wslcb-licensing-tracker"


class TestContactEmail:
    def test_env_name_follows_the_prefix(self):
        assert config.CONTACT_EMAIL_ENV == _EMAIL_ENV

    @pytest.mark.parametrize(
        "email",
        ["code@cannabis.observer", "a.b+tag@sub.example.org", "x_y-z@example.co"],
    )
    def test_valid(self, email):
        assert config.contact_email({_EMAIL_ENV: email}) == email

    def test_surrounding_whitespace_is_trimmed(self):
        assert config.contact_email({_EMAIL_ENV: "  code@cannabis.observer\n"}) == (
            "code@cannabis.observer"
        )

    def test_unset_is_an_error_naming_the_variable(self):
        with pytest.raises(config.ContactEmailError, match=_EMAIL_ENV):
            config.contact_email({})

    @pytest.mark.parametrize(
        "email",
        [
            "",
            "code",
            "code@",
            "@cannabis.observer",
            "code@localhost",
            "co de@cannabis.observer",
            "code@cannabis..observer",
            "code(x)@cannabis.observer",
            "code@cannabis.observer)",
            "co\\de@cannabis.observer",
            "code@cannabis.observer\r\nX-Injected: 1",
            "a@b@cannabis.observer",
        ],
    )
    def test_malformed_is_an_error(self, email):
        with pytest.raises(config.ContactEmailError, match=_EMAIL_ENV):
            config.contact_email({_EMAIL_ENV: email})


class TestUserAgent:
    def test_identifies_the_versioned_process_and_its_contact(self):
        ua = config.user_agent({_EMAIL_ENV: "code@cannabis.observer"})
        assert ua == (
            f"CannObserv-wslcb-licensing-tracker/{_VERSION} (+{_URL}; code@cannabis.observer)"
        )

    def test_strict_raises_without_a_contact(self):
        with pytest.raises(config.ContactEmailError):
            config.user_agent({})

    def test_fallback_drops_only_the_contact_and_logs_an_error(self, caplog):
        with caplog.at_level(logging.ERROR, logger="wslcb_licensing_tracker.config"):
            ua = config.user_agent_or_fallback({})
        assert ua == f"CannObserv-wslcb-licensing-tracker/{_VERSION} (+{_URL})"
        assert _EMAIL_ENV in caplog.text

    def test_fallback_is_the_full_string_when_configured(self):
        environ = {_EMAIL_ENV: "code@cannabis.observer"}
        assert config.user_agent_or_fallback(environ) == config.user_agent(environ)
