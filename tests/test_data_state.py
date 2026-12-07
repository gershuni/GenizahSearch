# -*- coding: utf-8 -*-
"""shared/data_state.py and the floors: what this computer has accepted from the update list.

Durable writes (a crash leaves the old file or the new one), a missing state and a damaged one
told apart and logged apart, the shipped floor when the state is gone, a lower sequence refused,
and each installed artifact's version as a floor of its own (shared/data_manifest.py).
"""
import json
import logging
import os

import pytest

from shared import data_manifest, data_signing_keys, data_state


@pytest.fixture(autouse=True)
def _app_logger_reaches_caplog(monkeypatch):
    """Records of the 'genizah' loggers reach caplog, whatever ran before.

    Importing genizah_core anywhere earlier in the run configures the app's 'genizah' logger
    with propagate=False (genizah_core.configure_logger), and caplog listens on the root
    logger: the log assertions here would then depend on which test files share the process.
    """
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)


@pytest.fixture
def path(tmp_path):
    return str(tmp_path / data_state.STATE_FILENAME)


def test_a_durable_write_fsyncs_replaces_and_leaves_no_temporary_file(path, monkeypatch):
    synced = []
    real_fsync = os.fsync
    monkeypatch.setattr(data_state.os, 'fsync', lambda fd: synced.append(fd) or real_fsync(fd))
    data_state.write_state_durable(path, {'state_format': 1, 'max_sequence': 3, 'installed': {}})
    assert synced                                   # the file (and the folder, where allowed)
    assert json.load(open(path))['max_sequence'] == 3
    assert os.listdir(os.path.dirname(path)) == [data_state.STATE_FILENAME]


def test_a_crash_between_the_write_and_the_replace_leaves_the_old_state(path, monkeypatch):
    data_state.write_state_durable(path, {'state_format': 1, 'max_sequence': 3, 'installed': {}})

    def boom(src, dst):
        raise OSError("power cut")
    monkeypatch.setattr(data_state, 'replace_file', boom)
    with pytest.raises(OSError):
        data_state.write_state_durable(path, {'state_format': 1, 'max_sequence': 9, 'installed': {}})
    assert json.load(open(path))['max_sequence'] == 3
    assert os.listdir(os.path.dirname(path)) == [data_state.STATE_FILENAME]


def test_a_missing_state_uses_the_shipped_floor_and_says_so(path, caplog):
    with caplog.at_level(logging.INFO):
        state, status = data_state.load_state(path)
    assert status == data_state.MISSING and state['max_sequence'] == 0
    assert any('no saved update-list state' in r.getMessage() and r.levelno == logging.INFO
               for r in caplog.records)
    assert data_state.effective_floor(state, shipped=12) == 12


@pytest.mark.parametrize('content', [b'{"state_format": 1, "max_seq', b'not json at all', b'[]',
                                     b'{"state_format": 1, "max_sequence": "17", "installed": {}}',
                                     b'{"state_format": 1, "max_sequence": -1, "installed": {}}',
                                     b'{"state_format": 7, "max_sequence": 1, "installed": {}}',
                                     b'\xff\xfe'])
def test_a_damaged_state_is_set_aside_logged_as_a_warning_and_the_shipped_floor_used(path, caplog, content):
    with open(path, 'wb') as f:
        f.write(content)
    with caplog.at_level(logging.INFO):
        state, status = data_state.load_state(path)
    assert status == data_state.MALFORMED and state['max_sequence'] == 0
    assert not os.path.exists(path)
    assert any(n.startswith(data_state.STATE_FILENAME + '.bad-') for n in os.listdir(os.path.dirname(path)))
    assert any('damaged' in r.getMessage() and r.levelno == logging.WARNING for r in caplog.records)


def test_the_floor_is_the_higher_of_the_saved_and_the_shipped_sequence(path):
    data_state.write_state_durable(path, {'state_format': 1, 'max_sequence': 20, 'installed': {}})
    state, _ = data_state.load_state(path)
    assert data_state.effective_floor(state, shipped=5) == 20
    assert data_state.effective_floor(state, shipped=30) == 30


def test_a_lower_sequence_is_refused_an_equal_one_accepted_and_a_higher_one_saved_at_once(path):
    data_state.accept_sequence(path, 10, shipped=0)
    assert json.load(open(path))['max_sequence'] == 10        # written before any download
    data_state.accept_sequence(path, 10, shipped=0)            # the same list read again
    with pytest.raises(data_state.RollbackRefused, match="older than one already accepted"):
        data_state.accept_sequence(path, 9, shipped=0)
    data_state.accept_sequence(path, 11, shipped=0)
    assert json.load(open(path))['max_sequence'] == 11


def test_a_deleted_state_still_refuses_a_list_below_the_shipped_floor(path):
    data_state.accept_sequence(path, 10, shipped=0)
    os.remove(path)
    with pytest.raises(data_state.RollbackRefused):
        data_state.accept_sequence(path, 4, shipped=8)


def test_installed_records_are_kept_and_forgotten(path):
    data_state.record_installed(path, 'pgp.db', '2.3.0', 'ab' * 32, 17)
    state, _ = data_state.load_state(path)
    assert data_state.installed_record(state, 'pgp.db')['version'] == '2.3.0'
    data_state.forget_installed(path, 'pgp.db')
    state, _ = data_state.load_state(path)
    assert data_state.installed_record(state, 'pgp.db') is None


@pytest.mark.parametrize('offered, installed, repair, allowed', [
    ('2.0.0', '1.0.0', False, True),
    ('1.0.0', '1.0.0', False, False),     # an update needs a newer version
    ('1.0.0', '1.0.0', True, True),       # a repair may reinstall the same one
    ('0.9.0', '1.0.0', True, False),      # never an older one
    ('0.9.0', '1.0.0', False, False),
    ('1.0.0', None, False, True),         # nothing known about the installed copy
    ('data-latest', None, True, False),   # an unreadable offered version is never allowed
    ('11.6.1-hotfix', '11.6.1', False, True),
])
def test_an_installed_version_is_a_floor_of_its_own(offered, installed, repair, allowed):
    assert data_manifest.version_allows(offered, installed, repair=repair) is allowed


def test_the_shipped_floor_is_not_below_the_newest_published_list():
    with open(os.path.join(os.path.dirname(__file__), 'fixtures', 'data_manifest_latest.json')) as f:
        latest = json.load(f)['sequence']
    assert data_signing_keys.MIN_MANIFEST_SEQUENCE >= latest, (
        "Raise MIN_MANIFEST_SEQUENCE in shared/data_signing_keys.py to the newest published list's "
        "sequence (scripts/sign_data_manifest.py prints it).")
