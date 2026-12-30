"""Tests for the record of settings changed while running."""

import pytest

from hgraph_oms.settings_log import SettingChange, SettingsLog


def _change(new: str) -> SettingChange:
    return SettingChange(setting="role", name="kim", old_value="", new_value=new, changed_by="rae")


def test_changes_are_kept_newest_first(oms_db):
    log = SettingsLog(oms_db)
    for role in ("Sales", "Trader", "Ops"):
        with log.recording(_change(role)):
            pass
    assert [change.new_value for change in log.latest(2)] == ["Ops", "Trader"]


def test_a_change_that_fails_is_not_recorded(oms_db):
    log = SettingsLog(oms_db)
    with pytest.raises(ValueError), log.recording(_change("Sales")):
        raise ValueError("refused")
    assert log.latest() == []
