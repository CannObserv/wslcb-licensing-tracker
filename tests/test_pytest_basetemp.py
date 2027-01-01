"""Guard: pytest keeps one basetemp, the last run's, passed or failed (#200, #395).

The host's disk GC owns tooling garbage, not a repo's test residue
(maintaining-host-disk ``references/repo-knobs.md``). Without the count, pytest
keeps its last three ``/tmp/pytest-of-<user>/pytest-N`` trees. Read from the
live config, so a rename or a typo in ``pyproject.toml`` fails here rather than
silently restoring the default.
"""

import pytest


def test_keeps_one_basetemp(pytestconfig: pytest.Config) -> None:
    assert int(pytestconfig.getini("tmp_path_retention_count")) == 1


def test_a_passing_run_leaves_its_tmp_paths(pytestconfig: pytest.Config) -> None:
    """Under ``"failed"`` it deletes them, leaving the shared ``pytest-current``
    link dead. Runs that end together all try to remove it, and in pytest 9.2.0
    the loser exits 1 with every test passed (#395)."""
    assert pytestconfig.getini("tmp_path_retention_policy") == "all"
