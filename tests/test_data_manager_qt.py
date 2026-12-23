# -*- coding: utf-8 -*-
"""desktop/data_manager.py: the rows, their actions, the banner, Remove, and nothing at construction.

The background threads run synchronously here (``run()`` called directly); the list comes from a
fake release signed with a throwaway key.
"""
import sqlite3
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QPushButton  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_manager as dmg  # noqa: E402
from desktop import data_update as du  # noqa: E402
from shared import data_catalog as dc  # noqa: E402
from shared import data_manifest, data_signing  # noqa: E402
from tests.data_release_fakes import FakeRelease, manifest_bytes, new_key, sqlite_entry  # noqa: E402

KEY_ID, KEY, KEYS = new_key()


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


@pytest.fixture(autouse=True)
def _slot_errors_fail(monkeypatch):
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    yield
    assert not errors, errors


def make_db(path, version):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO meta VALUES ('version', ?)", (version,))
    conn.commit()
    conn.close()
    return path.read_bytes()


def buttons(dlg):
    return {b.objectName(): b for b in dlg.findChildren(QPushButton) if ':' in b.objectName()}


def listed(offers=None, status=data_manifest.VERIFIED, detail=''):
    return dmg.ListResult(status, offers or {}, detail, sequence=3)


def test_constructing_the_window_starts_no_thread(monkeypatch):
    started = []
    monkeypatch.setattr(dmg.InspectThread, 'start', lambda self: started.append('inspect'))
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: started.append('list'))
    dmg.DataManagerDialog(None, data_dir='/nonexistent')
    assert started == []


def test_a_missing_optional_database_reads_download_and_a_verified_offer_enables_it(tmp_path):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    offer = data_manifest.parse_offer('pgp.db', sqlite_entry(b'x' * 10, 'pgp.db', '2.0.0'))
    dlg._on_listed(listed({'pgp.db': offer}))
    b = buttons(dlg)
    assert b['pgp.db:download'].text() == 'Download' and b['pgp.db:download'].isEnabled()
    assert 'nli_crossref.db:download' not in b              # not offered: no button, not an empty result
    names = [s.name for s in dc.SPECS]
    assert dlg.table.item(names.index('pgp.db'), 4).text() == 'Not installed'
    assert 'verified' in dlg.banner.text()


@pytest.mark.parametrize('status, words', [
    (data_manifest.UNVERIFIED, 'could not be verified'),
    (data_manifest.UNAVAILABLE, 'unavailable right now'),
    (data_manifest.RATE_LIMITED, 'limiting requests'),
    (data_manifest.FAILED, 'could not be read'),
])
def test_a_list_that_cannot_be_used_shows_why_and_offers_nothing(tmp_path, status, words):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg._on_listed(listed(status=status, detail='no signature by a trusted key'))
    assert words in dlg.banner.text()
    assert not any(n.endswith(':download') for n in buttons(dlg))


def test_a_build_with_no_key_says_so_without_asking_github(tmp_path):
    """No key pinned: nothing can be verified, so the list is not fetched, and the banner says
    why (before, GitHub's "no list yet" read as "unavailable right now; try later")."""
    def get(url, **kw):
        raise AssertionError(f"fetched {url}")
    result = dmg.read_list(str(tmp_path), get=get, release_url=du.RELEASE_URL, keys={}, revoked=(),
                           shipped_floor=0)
    assert result.status == data_manifest.UNVERIFIED and result.detail == data_signing.NO_KEY_PINNED
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg._on_listed(result)
    assert 'no key to verify the update list' in dlg.banner.text()
    assert 'try later' not in dlg.banner.text() and 'could not be verified' not in dlg.banner.text()
    assert not any(n.endswith(':download') for n in buttons(dlg))


def every_action(tmp_path, monkeypatch):
    """A window whose rows carry every action: Install, Update, Repair, Check, Remove, Build."""
    from shared.data_manifest import Offer, Part
    data_dir = tmp_path / 'data'
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'bundle'))
    monkeypatch.setattr(dmg, 'corpus_available', lambda: True)       # Build shows on the index row
    make_db(data_dir / 'pgp_data' / 'pgp.db', '1.0.0')
    make_db(data_dir / 'nli_data' / 'nli_crossref.db', '1.4.0')
    make_db(data_dir / 'fist_data' / 'visual_similarity.db', '1.0')
    url = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/"

    def offer(name, version, size, kind='sqlite'):
        return Offer(name=name, kind=kind, version=version, parts=[Part(url + name, size, 'a' * 64)],
                     bytes=size, sha256='a' * 64, sequence=3)
    dlg = dmg.DataManagerDialog(None, data_dir=str(data_dir))
    t = dmg.InspectThread(str(data_dir), index_dir=str(tmp_path / 'index'))
    t.inspected.connect(dlg._on_inspected)
    t.run()
    dlg._on_listed(listed({'pgp.db': offer('pgp.db', '2.0.0', 171_229_184),
                           'nli_crossref.db': offer('nli_crossref.db', '1.4.0', 272_809_984),
                           'fjms_enrichment.db': offer('fjms_enrichment.db', '5.1.1', 1_735_512_064),
                           'Transcriptions.txt': offer('Transcriptions.txt', '2025.11.1', 1_400_000_000,
                                                       kind='file')}))
    return dlg


def test_every_button_in_the_table_shows_its_whole_label(tmp_path, monkeypatch):
    """The columns but the name fit their contents: at a fixed 100 px the action buttons
    were squeezed ("emov", "lpdat") and the install button lost its name."""
    dlg = every_action(tmp_path, monkeypatch)
    dlg.show()
    APP.processEvents()
    shown = [b for b in buttons(dlg).values() if b.isVisible()]
    assert {b.objectName().split(':')[1] for b in shown} >= {
        dc.DOWNLOAD, dc.UPDATE, dc.REPAIR, dc.CHECK, dc.REMOVE, dc.BUILD}
    for b in shown:
        assert b.width() >= b.minimumSizeHint().width(), (b.objectName(), b.text(), b.width())
    for column in range(1, len(dmg.COLUMNS)):
        assert dlg.table.columnWidth(column) >= dlg.table.sizeHintForColumn(column) - 1, column
    dlg.close()


def test_the_window_widens_to_its_columns_up_to_the_screen(tmp_path, monkeypatch):
    from PyQt6.QtCore import QRect
    dlg = every_action(tmp_path, monkeypatch)
    dlg.resize(dlg.minimumWidth(), dlg.height())
    dlg.widen_to_contents(QRect(0, 0, 4000, 2000))
    dlg.show()
    APP.processEvents()
    assert dlg.table.horizontalScrollBar().maximum() == 0           # every column in view
    assert dlg.table.columnWidth(0) >= dlg.table.sizeHintForColumn(0) - 1   # and the names whole
    narrow = QRect(0, 0, dlg.minimumWidth() + 10, 2000)
    before = dlg.width()
    dlg.widen_to_contents(narrow)
    assert dlg.width() == before                                     # a wider window is never narrowed
    dlg.close()


def test_reading_the_list_from_a_signed_release(tmp_path):
    rel = FakeRelease()
    body = manifest_bytes(4, {'pgp.db': sqlite_entry(b'p' * 9, 'pgp.db', '2.0.0'),
                              'blau.db': sqlite_entry(b'b', 'blau.db', '1.0.0')})
    rel.put(data_signing.envelope_name(4), data_signing.make_envelope(body, [(KEY_ID, KEY)]))
    result = dmg.read_list(str(tmp_path), get=rel.get, release_url=du.RELEASE_URL, keys=KEYS, revoked=(),
                           shipped_floor=0)
    assert result.status == data_manifest.VERIFIED and set(result.offers) == {'pgp.db'}
    unsigned = dmg.read_list(str(tmp_path / 'other'), get=rel.get, release_url=du.RELEASE_URL, keys={},
                             revoked=(), shipped_floor=0)
    assert unsigned.status == data_manifest.UNVERIFIED and data_signing.NO_KEY_PINNED in unsigned.detail


def test_inspection_runs_off_the_ui_thread_object_and_fills_the_rows(tmp_path, monkeypatch):
    data_dir, bundle = tmp_path / 'data', tmp_path / 'bundle'
    make_db(bundle / 'pgp_data' / 'pgp.db', '1.0.0')
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    dlg = dmg.DataManagerDialog(None, data_dir=str(data_dir))
    t = dmg.InspectThread(str(data_dir), index_dir=str(tmp_path / 'index'))
    t.inspected.connect(dlg._on_inspected)
    t.run()
    row = dlg.rows['pgp.db']
    assert row.status == dc.INSTALLED and row.disk.source == dc.BUNDLED and row.disk.version == '1.0.0'
    assert dlg.rows['main-index'].status == dc.ABSENT


def test_remove_names_both_versions_deletes_only_the_downloaded_copy_and_forgets_it(tmp_path, monkeypatch):
    data_dir, bundle = tmp_path / 'data', tmp_path / 'bundle'
    make_db(bundle / 'pgp_data' / 'pgp.db', '1.0.0')
    make_db(data_dir / 'pgp_data' / 'pgp.db', '2.3.0')
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    from shared import data_state
    data_state.record_installed(data_state.state_path(str(data_dir)), 'pgp.db', '2.3.0', 'a' * 64, 3)
    dlg = dmg.DataManagerDialog(None, data_dir=str(data_dir))
    disk = dc.inspect_artifact(dc.spec('pgp.db'), str(data_dir), str(bundle))
    asked = []
    assert dlg.remove(dc.spec('pgp.db'), disk, confirm=lambda t: asked.append(t) or True)
    assert '2.3.0' in asked[0] and '1.0.0' in asked[0]
    assert not (data_dir / 'pgp_data' / 'pgp.db').exists() and (bundle / 'pgp_data' / 'pgp.db').exists()
    state, _ = data_state.load_state(data_state.state_path(str(data_dir)))
    assert 'pgp.db' not in state['installed']
    bundled = dc.inspect_artifact(dc.spec('pgp.db'), str(data_dir), str(bundle))
    assert not dlg.remove(dc.spec('pgp.db'), bundled, confirm=lambda t: True)   # a bundled copy stays


def test_removing_the_transcriptions_removes_their_credit_too(tmp_path, monkeypatch):
    data_dir, bundle = tmp_path / 'data', tmp_path / 'bundle'
    corpus = data_dir / 'corpus' / dc.CORPUS_NAME
    corpus.parent.mkdir(parents=True)
    corpus.write_text('==> x <==\n', encoding='utf-8')
    assert dc.write_corpus_attribution(str(corpus))
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    dlg = dmg.DataManagerDialog(None, data_dir=str(data_dir))
    disk = dc.inspect_artifact(dc.spec(dc.CORPUS_NAME), str(data_dir), str(bundle))
    assert disk.source == dc.DOWNLOADED
    assert dlg.remove(dc.spec(dc.CORPUS_NAME), disk, confirm=lambda t: True)
    assert not corpus.exists() and not (corpus.parent / dc.CORPUS_ATTRIBUTION_NAME).exists()


@pytest.mark.parametrize('removable', [True, False])
def test_remove_opens_the_shelf_tree_again_whether_or_not_the_file_went(tmp_path, monkeypatch, removable):
    """Remove closes every database first (release_sidecar_handles), the shelf tree with them."""
    path = tmp_path / 'pgp_data' / 'pgp.db'
    make_db(path, '2.0.0')
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    if not removable:
        def locked(p):
            raise PermissionError(32, "The process cannot access the file", str(p))
        monkeypatch.setattr(dmg.os, 'remove', locked)
        monkeypatch.setattr(dmg.QMessageBox, 'warning', lambda *a: None)
    reopened = []
    monkeypatch.setattr(du, 'reopen_shelf_tree', lambda win: reopened.append(win))
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    disk = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, path=str(path), version='2.0.0')
    assert dlg.remove(dc.spec('pgp.db'), disk, confirm=lambda t: True) is removable
    assert reopened == [None]


class SyncDownload(du.SidecarDownloadThread):
    responses = {}

    def __init__(self, it, tmp, get=None):
        super().__init__(it, tmp, get=lambda url, **k: SyncDownload.responses[url])

    def start(self):
        self.run()


def test_an_install_runs_through_the_update_run_and_the_row_follows_it(tmp_path, monkeypatch):
    data = make_db(tmp_path / 'src' / 'pgp.db', '2.0.0')
    entry = sqlite_entry(data, 'pgp.db', '2.0.0')

    class Resp:
        status_code = 200
        headers = {'content-length': str(len(data))}

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size=None):
            yield data

        def close(self):
            pass

    SyncDownload.responses = {entry['parts'][0]['url']: Resp()}
    monkeypatch.setattr(du, 'SidecarDownloadThread', SyncDownload)
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    entry['sequence'] = 3
    dlg._on_listed(listed({'pgp.db': data_manifest.parse_offer('pgp.db', entry, sequence=3)}))
    dlg.act('pgp.db', dc.DOWNLOAD)
    assert dlg.run.items[0].state == du.REPLACED
    assert (tmp_path / 'data' / 'pgp_data' / 'pgp.db').read_bytes() == data
    # It was not on this computer: installed, by its plain name.
    assert dlg.banner.text().startswith('The research data is installed.\nPGP documents ')


# Not enough disk space for a database: the line and "Move the data to another drive..." under the
# summary, when the data (and the folder that lacked room) can be moved (data location, board 9).

def _install_pgp(tmp_path, monkeypatch, *, free=None, offer=True):
    """Download pgp.db through the Data Manager's run; ``free``: the disk's free space."""
    from desktop import data_move_ask
    data = make_db(tmp_path / 'src' / 'pgp.db', '2.0.0')
    entry = sqlite_entry(data, 'pgp.db', '2.0.0')

    class Resp:
        status_code = 200
        headers = {'content-length': str(len(data))}

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size=None):
            yield data

        def close(self):
            pass

    seen = {'offered': [], 'asked': [], 'restarts': []}
    SyncDownload.responses = {entry['parts'][0]['url']: Resp()}
    monkeypatch.setattr(du, 'SidecarDownloadThread', SyncDownload)
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    if free is not None:
        monkeypatch.setattr(du.shutil, 'disk_usage', lambda p: type('U', (), {'free': free})())
    monkeypatch.setattr(data_move_ask, 'can_offer', lambda folder: seen['offered'].append(folder) or offer)
    monkeypatch.setattr(data_move_ask, 'ask', lambda parent, **kw: seen['asked'].append((parent, kw)) or 'cancelled')
    monkeypatch.setattr(data_move_ask, 'restart_program',
                        lambda dialog, window: seen['restarts'].append((dialog, window)) or True)
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path / 'data'))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    entry['sequence'] = 3
    dlg._on_listed(listed({'pgp.db': data_manifest.parse_offer('pgp.db', entry, sequence=3)}))
    assert dlg.btn_move_data.isHidden() and dlg.move_line.isHidden(), "nothing offered before a run"
    dlg.act('pgp.db', dc.DOWNLOAD)
    return dlg, seen


def test_a_database_without_room_offers_to_move_the_data(tmp_path, monkeypatch):
    dlg, seen = _install_pgp(tmp_path, monkeypatch, free=10)
    assert dlg.run.items[0].state == du.FAILED
    assert seen['offered'] == [str(tmp_path / 'data' / 'pgp_data')]
    assert not dlg.btn_move_data.isHidden() and dlg.btn_move_data.text() == "Move the data to another drive..."
    assert not dlg.move_line.isHidden()
    assert dlg.move_line.text().startswith("Or move the research data to a drive with more room.")
    dlg.btn_move_data.click()
    assert len(seen['asked']) == 1 and seen['asked'][0][0] is dlg
    assert seen['asked'][0][1]['restart']() is True and seen['restarts'] == [(dlg, None)]


def test_without_a_move_to_offer_the_summary_is_as_it_was(tmp_path, monkeypatch):
    dlg, seen = _install_pgp(tmp_path, monkeypatch, free=10, offer=False)
    assert dlg.run.items[0].state == du.FAILED and seen['offered']
    assert dlg.btn_move_data.isHidden() and dlg.move_line.isHidden()


def test_a_run_with_room_offers_no_move(tmp_path, monkeypatch):
    dlg, seen = _install_pgp(tmp_path, monkeypatch)
    assert dlg.run.items[0].state == du.REPLACED
    assert seen['offered'] == [] and dlg.btn_move_data.isHidden() and dlg.move_line.isHidden()


def test_only_a_failed_attempt_offers_the_move(tmp_path, monkeypatch):
    from desktop import data_move_ask
    monkeypatch.setattr(data_move_ask, 'can_offer', lambda folder: True)
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path / 'data'))
    room = str(tmp_path / 'data' / 'pgp_data')
    for state, shown in ((du.CANCELLED, False), (du.REPLACED, False), (du.FAILED, True)):
        dlg._offer_move([du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', state=state, room_folder=room)])
        assert dlg.btn_move_data.isHidden() is not shown, state


def test_a_failed_attempt_is_shown_as_retryable_or_failed():
    row = dc.Row('pgp.db', dc.ABSENT, '', (dc.DOWNLOAD,))
    item = du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', state=du.FAILED, reason='offline',
                         retryable=True)
    assert dmg.overlay(row, item).status == dc.RETRYABLE
    item.retryable = False
    assert dmg.overlay(row, item).status == dc.FAILED
    item.state = du.DOWNLOADING
    item.done, item.total = 50, 200
    over = dmg.overlay(row, item)
    assert over.status == dc.DOWNLOADING and over.detail == '25%' and over.actions == ()


def test_the_install_hint_opens_the_manager_at_its_row(monkeypatch):
    opened = []
    monkeypatch.setattr(dmg, 'open_data_manager', lambda win, focus=None: opened.append(focus))
    assert dmg.install_hint(None, 'catalog_text.db', ask=lambda t: 'Catalogue text data is not installed' in t)
    assert opened == ['catalog_text.db']
    assert not dmg.install_hint(None, 'catalog_text.db', ask=lambda t: False)


def test_the_update_offer_can_open_the_manager_instead(monkeypatch):
    opened = []
    monkeypatch.setattr(dmg, 'open_data_manager', lambda win, focus=None: opened.append(win))
    upd = {'name': 'pgp.db', 'current': '1.0.0', 'available': '2.0.0', 'size_mb': 1, 'url': 'x', 'subdir': 'pgp_data'}
    assert du.offer_data_update(None, [upd], ask=lambda t: du.MANAGE) is None
    assert opened == [None]


def test_a_missing_database_is_told_from_one_that_is_there(tmp_path, monkeypatch):
    data_dir, bundle = tmp_path / 'data', tmp_path / 'bundle'
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(data_dir))
    assert dmg.missing('shelfmark_tree.db')
    make_db(bundle / 'shelfmark_tree_data' / 'shelfmark_tree.db', '1')
    assert not dmg.missing('shelfmark_tree.db')
    assert not dmg.missing('main-index')                     # the index has its own offer


def test_pick_from_the_shelf_shows_and_offers_to_install_a_missing_tree(tmp_path, monkeypatch):
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'bundle'))
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(tmp_path / 'data'))
    monkeypatch.delenv('SHELFMARK_TREE_ENABLED', raising=False)
    assert dmg.shelf_button_shown(True)
    assert dmg.shelf_button_shown(False)                     # switched on, file missing: shown
    monkeypatch.setenv('SHELFMARK_TREE_ENABLED', '0')
    assert not dmg.shelf_button_shown(False)                 # switched off: absent, as before
    opened = []
    monkeypatch.setattr(dmg, 'open_data_manager', lambda win, focus=None: opened.append(focus))
    assert dmg.hint_if_missing(None, 'shelfmark_tree.db', ask=lambda t: True)
    assert opened == ['shelfmark_tree.db']


def test_settings_summarizes_the_data_and_leaves_the_items_to_the_manager(tmp_path, monkeypatch):
    """The Settings "Research data" box (2026-12-07): the index, the databases together, the optional
    ones; one Manage data... button, no row per database, no Zenodo button."""
    import inspect

    from desktop import settings_dialogs
    from shared.config import Config
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'program'))
    monkeypatch.setattr(Config, 'INDEX_DIR', str(tmp_path / 'Index'))
    data = tmp_path / 'data'
    lines = dmg.settings_summary(str(data))
    n = len(dc.recommended_specs(kind=dc.SQLITE))
    assert lines[0] == ("Search index", "Not installed", False)
    assert lines[1] == ("Research databases", f"0 of {n} installed", False)
    assert ("Visual similarity", "Not installed (optional)", False) in lines
    pgp = dc.spec('pgp.db')
    (data / pgp.subdir).mkdir(parents=True)
    (data / pgp.subdir / pgp.name).write_bytes(b'x')
    (tmp_path / 'Index' / 'tantivy_db').mkdir(parents=True)
    (tmp_path / 'Index' / 'tantivy_db' / 'meta.json').write_text('{}')     # an index Tantivy opens
    (tmp_path / 'Index' / 'tantivy_db' / 'index_source.json').write_text('{"source": "downloaded", "version": "2026.12.6"}')
    lines = dmg.settings_summary(str(data))
    assert lines[0] == ("Search index", "Installed · 2026.12.6", True)
    assert lines[1] == ("Research databases", f"1 of {n} installed", False)
    src = inspect.getsource(settings_dialogs)
    assert "settings_summary()" in src and "self._open_data_manager()" in src
    assert "install:{artifact}" not in src and 'tr("Download Transcriptions (Zenodo)")' not in src


# ── Opened from Settings ────────────────────────────────────────────


@pytest.fixture
def quiet_manager(tmp_path, monkeypatch):
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(tmp_path))
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_list', lambda self: None)


def test_opened_from_settings_it_stays_in_front_of_settings_until_closed(quiet_manager):
    """Settings is modal: a manager that belonged to the main window fell behind it when the app
    was activated again, and stayed open after Settings closed. Opened from Settings, it is
    Settings' window-modal child; closed, it is the main window's again."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QDialog, QWidget
    main = QWidget()
    settings = QDialog(main)
    dlg = dmg.open_data_manager(main, over=settings)
    assert dlg.parent() is settings and dlg.isWindow() and dlg.isVisible()
    assert dlg.windowModality() == Qt.WindowModality.WindowModal
    dlg.reject()
    assert dlg.parent() is main and dlg.isWindow()
    assert dlg.windowModality() == Qt.WindowModality.NonModal
    again = dmg.open_data_manager(main)          # from the main window: the same one, modeless
    assert again is dlg and dlg.parent() is main
    assert dlg.windowModality() == Qt.WindowModality.NonModal
    dlg.reject()


def test_settings_opens_the_manager_over_itself(monkeypatch):
    from desktop.settings_dialogs import SettingsDialog
    calls = []
    monkeypatch.setattr(dmg, 'open_data_manager', lambda main_win, focus=None, over=None: calls.append((main_win, focus, over)))

    class FakeSettings:
        main_win = object()

    fake = FakeSettings()
    SettingsDialog._open_data_manager(fake, focus='pgp.db')
    assert calls == [(fake.main_win, 'pgp.db', fake)]


def test_a_deleted_manager_is_replaced(quiet_manager):
    from PyQt6 import sip
    from PyQt6.QtWidgets import QWidget
    main = QWidget()
    first = dmg.open_data_manager(main)
    first.reject()
    sip.delete(first)
    second = dmg.open_data_manager(main)
    assert second is not first and not sip.isdeleted(second) and main._data_manager is second
    second.reject()


# ── A list already read, a forced read, and install ─────────────────


def test_check_for_updates_reads_the_list_anew_and_opening_may_take_a_kept_read(tmp_path, monkeypatch):
    started = []
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: started.append(self.fresh))
    monkeypatch.setattr(dmg.InspectThread, 'start', lambda self: None)
    from PyQt6.QtWidgets import QWidget
    main = QWidget()
    dlg = dmg.open_data_manager(main)
    assert started == [False]                    # within ten minutes the startup check's read serves
    dlg.btn_check.click()
    assert started == [False, True]              # "Check for updates" never takes a kept read
    dlg.reject()


def test_a_list_handed_over_is_shown_not_read_again(tmp_path, monkeypatch):
    started = []
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: started.append(self.fresh))
    monkeypatch.setattr(dmg.InspectThread, 'start', lambda self: None)
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(tmp_path))
    from PyQt6.QtWidgets import QWidget
    offer = data_manifest.parse_offer('pgp.db', sqlite_entry(b'x' * 10, 'pgp.db', '2.0.0'))
    result = listed({'pgp.db': offer})
    dlg = dmg.open_data_manager(QWidget(), list_result=result)
    assert started == [] and dlg.list_result is result and 'verified' in dlg.banner.text()
    dlg.reject()


def test_install_with_nothing_offered_starts_nothing(tmp_path):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg._on_listed(listed({}))
    ended = []
    dlg.install_ended.connect(ended.append)
    assert not dlg.install(['pgp.db', 'main-index']) and dlg.run is None and ended == []


def test_settings_rows_ask_the_disk_and_the_recorded_version(tmp_path, monkeypatch):
    from shared import data_state
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'bundle'))
    assert dmg.settings_state('catalog_text.db', str(tmp_path)) == (False, None)
    make_db(tmp_path / 'catalog_data' / 'catalog_text.db', '3')
    assert dmg.settings_state('catalog_text.db', str(tmp_path)) == (True, None)
    data_state.record_installed(data_state.state_path(str(tmp_path)), 'catalog_text.db', '2026.1', 'a' * 64, 2)
    assert dmg.settings_state('catalog_text.db', str(tmp_path)) == (True, '2026.1')
    monkeypatch.setattr(du, 'local_version', lambda name: None)          # there, but its service refuses it
    make_db(tmp_path / 'pgp_data' / 'pgp.db', '1.0.0')
    assert dmg.settings_state('pgp.db', str(tmp_path)) == (False, None)
    monkeypatch.setattr(du, 'local_version', lambda name: '1.0.0')
    assert dmg.settings_state('pgp.db', str(tmp_path)) == (True, '1.0.0')


def test_settings_counts_every_recommended_database():
    """The Settings box counts the recommended databases together (one line), through
    ``settings_summary``; each item is installed in the Data Manager."""
    import inspect

    src = inspect.getsource(dmg.settings_summary)
    assert "dc.recommended_specs(kind=dc.SQLITE)" in src and "missing(s.name, data_dir)" in src
    from desktop import settings_dialogs
    assert "sources.append" not in inspect.getsource(settings_dialogs)


# ── From a folder or zip file (an offline data pack) ────────────────


@pytest.fixture
def pack(tmp_path, monkeypatch):
    """A pack holding pgp.db (not installed: complete), nli_crossref.db (one of its two parts:
    incomplete) and fjms_enrichment.db (an older one than installed); the test key pinned and
    every thread run on the caller's thread."""
    from desktop import offline_pack as dop
    from shared import data_signing_keys
    from shared import offline_pack as op
    from tests.offline_pack_fakes import KEYS as PACK_KEYS
    from tests.offline_pack_fakes import db_bytes, db_entry, envelope, write_pack
    monkeypatch.setattr(data_signing_keys, 'KEYS', PACK_KEYS)
    monkeypatch.setattr(data_signing_keys, 'REVOKED', frozenset())
    monkeypatch.setattr(data_signing_keys, 'MIN_MANIFEST_SEQUENCE', 0)
    monkeypatch.setattr(dop.LookThread, 'start', lambda self: self.run())
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'bundle'))
    data_dir = tmp_path / 'data'
    make_db(data_dir / 'fist_data' / 'fjms_enrichment.db', '6.0.0')
    pgp, pgp_parts = db_entry('pgp.db', db_bytes('2.0.0'), '2.0.0', subdir='pgp_data')
    nli, nli_parts = db_entry('nli_crossref.db', db_bytes('1.5.0'), '1.5.0', parts=2, subdir='nli_data')
    fjms, fjms_parts = db_entry('fjms_enrichment.db', db_bytes('5.0.0'), '5.0.0', subdir='fist_data')
    first = sorted(nli_parts)[0]
    path = write_pack(tmp_path / 'GenizahSearch-data-4-databases-1of2.zip',
                      envelope(4, {'pgp.db': pgp, 'nli_crossref.db': nli, 'fjms_enrichment.db': fjms}),
                      {**pgp_parts, first: nli_parts[first], **fjms_parts},
                      readme=op.readme_text(4, 'databases', [('GenizahSearch-data-4-databases-2of2.zip',
                                                              [sorted(nli_parts)[1]])]))
    return str(data_dir), path


def test_install_from_file_lists_each_artifact_with_what_the_files_hold(pack, monkeypatch):
    data_dir, path = pack
    dlg = dmg.DataManagerDialog(None, data_dir=data_dir)
    assert dlg.btn_from_file.text() == 'From a folder or zip file...'
    # Its menu: the folder the files were saved in, or a zip of it (or the files themselves).
    assert [a.text() for a in dlg.btn_from_file.menu().actions()] == ['A folder...', 'A zip file...']
    picked = []
    box = dlg.install_from_file(pick=lambda parent: picked.append(parent) or [path])
    assert picked == [dlg] and box.parent() is dlg and box.windowTitle() == 'From a folder or zip file'
    states = {name: label.text() for name, label in box.states.items()}
    assert states == {
        'pgp.db': 'complete in these files: install version 2.0.0 (0.0 MB)',            # a few KB
        'fjms_enrichment.db': 'the installed version is newer',
        'nli_crossref.db': 'incomplete: part 2 is in another file of this pack (GenizahSearch-data-4-databases-2of2.zip)'}
    assert set(box.checks) == {'pgp.db'} and box.checks['pgp.db'].isChecked()
    assert box.btn_install.isEnabled() and 'verified' in box.status.text()
    box.checks['pgp.db'].setChecked(False)
    assert not box.btn_install.isEnabled()
    box.close()


def test_install_from_file_runs_the_update_run_with_the_packs_get(pack, monkeypatch):
    data_dir, path = pack
    made = []

    class Run(du.DataUpdateRun):
        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            made.append((self, kw))

        def start(self):
            self.started = True
    monkeypatch.setattr(du, 'DataUpdateRun', Run)
    inspected = []
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: inspected.append(1))
    dlg = dmg.DataManagerDialog(None, data_dir=data_dir)
    box = dlg.install_from_file(pick=lambda parent: [path])
    box.btn_install.click()
    [(run, kw)] = made
    assert kw['from_file'] and not kw['dialog'] and [i.name for i in run.items] == ['pgp.db']
    thread = kw['thread_factory'](run.items[0], str(dlg.data_dir) + '/pgp.db.tmp')
    assert thread._get == box.result_look.pack.get                 # the pack's files, never the network
    assert dlg.run is run                                          # the manager's rows follow it
    run.items[0].state, run.items[0].done, run.items[0].total = du.DOWNLOADING, 1, 4
    run.item_changed.emit(run.items[0])
    from PyQt6.QtWidgets import QLabel
    holder = dlg.table.cellWidget([s.name for s in dc.SPECS].index('pgp.db'), 4)    # its figures, over a bar
    assert holder.findChild(QLabel, 'progress words').text() == 'Installing from the file: 25%'
    from shared import data_state
    assert data_state.load_state(data_state.state_path(data_dir))[0]['max_sequence'] == 4   # floor on Install
    box.close()


# ── After the first clean-machine test (2026-12-07) ─────────────────


def test_check_says_checking_then_ok(tmp_path, monkeypatch):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    started = []
    monkeypatch.setattr(dlg, 'start_inspection', lambda deep=None: started.append(deep))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['pgp.db'] = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='1.0.0', size=10)
    dlg.refresh()
    names = [s.name for s in dc.SPECS]
    row = names.index('pgp.db')
    buttons(dlg)['pgp.db:check'].click()
    assert started == ['pgp.db'] and dlg.table.item(row, 4).text() == "Checking..."
    assert not buttons(dlg)['pgp.db:check'].isEnabled()
    fine = dict(dlg.disk)
    dlg._on_inspected(fine, 'pgp.db')
    assert dlg.table.item(row, 4).text() == "Checked just now: OK" and buttons(dlg)['pgp.db:check'].isEnabled()
    dlg._on_inspected(fine)                                   # a later plain inspection keeps the result
    assert dlg.table.item(row, 4).text() == "Checked just now: OK"
    buttons(dlg)['pgp.db:check'].click()
    damaged = dict(fine, **{'pgp.db': dc.DiskState(status=dc.CORRUPT, source=dc.DOWNLOADED, size=10)})
    dlg._on_inspected(damaged, 'pgp.db')
    assert dlg.table.item(row, 4).text() == "Damaged"


def test_the_transcriptions_row_says_what_it_is_for_and_is_not_needed_with_an_index(tmp_path):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    row = [s.name for s in dc.SPECS].index(dc.CORPUS_NAME)
    assert dlg.table.item(row, 0).text() == "Transcriptions (MiDRASH)\nOnly to build the index on this computer"
    assert dlg.table.item(row, 4).text() == "Not installed"
    index = next(s.name for s in dc.SPECS if s.kind == dc.INDEX)
    dlg.disk[index] = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, size=10)
    dlg.refresh()
    assert dlg.table.item(row, 4).text() == "Not needed: the index is installed"


def test_the_index_row_follows_its_download_with_figures_and_a_bar(tmp_path, monkeypatch):
    from PyQt6.QtCore import QObject, pyqtSignal
    from PyQt6.QtWidgets import QLabel, QProgressBar

    from desktop import index_download as idl

    class Download(QObject):
        progressed = pyqtSignal(str, object, object)
        finished = pyqtSignal(bool, str)
        stage, done, total = '', 0, 0

        def is_active(self):
            return True

    dl = Download()
    window = type('Window', (), {'_index_build_running': lambda self: False})()
    monkeypatch.setattr(idl, 'active', lambda win: dl)
    dlg = dmg.DataManagerDialog(window, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    row = next(i for i, s in enumerate(dc.SPECS) if s.kind == dc.INDEX)
    assert dlg.table.item(row, 4).text() == "Downloading" and dlg.table.cellWidget(row, 4) is None
    mb = 1024 * 1024
    dl.stage, dl.done, dl.total = idl.DOWNLOAD, 512 * mb, 1024 * 3 * mb
    dl.progressed.emit(dl.stage, dl.done, dl.total)
    holder = dlg.table.cellWidget(row, 4)
    assert holder.findChild(QLabel, 'progress words').text() == "Downloading 16%: 512.0 MB of 3.0 GB"
    assert holder.findChild(QProgressBar, 'progress bar').value() == 166
    dl.done = 1024 * mb
    dl.progressed.emit(dl.stage, dl.done, dl.total)
    assert dlg.table.cellWidget(row, 4) is holder                 # updated in place
    assert holder.findChild(QLabel, 'progress words').text() == "Downloading 33%: 1.0 GB of 3.0 GB"
    dl.stage = idl.UNPACK
    dl.progressed.emit(dl.stage, 1, 2)
    assert dlg.table.cellWidget(row, 4) is None and dlg.table.item(row, 4).text() == "Unpacking"
    # Started by the first-run window, not this one: its end still reads the files again (Codex, PR 254).
    inspected = []
    monkeypatch.setattr(dlg, 'start_inspection', lambda deep=None: inspected.append(deep))
    dl.finished.emit(True, '')
    assert inspected == [None]


@pytest.mark.parametrize('answer', [False, True], ids=['kept', 'replaced'])
def test_repair_on_an_index_built_here_asks_first_with_keeping_it_the_default(tmp_path, monkeypatch, answer):
    """The V0.7 pages: an index built here may hold them and the downloaded one does not."""
    from PyQt6.QtWidgets import QMessageBox
    window = type('Window', (), {'_index_build_running': lambda self: False})()
    dlg = dmg.DataManagerDialog(window, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['main-index'] = dc.DiskState(status=dc.INSTALLED, source=dc.BUILT_HERE, path=str(tmp_path),
                                          built_from=('Transcriptions.txt', dc.V07_CORPUS_NAME))
    offer = type('Offer', (), {'version': '2026.12.6', 'bytes': 10, 'download_bytes': 10})()
    dlg._on_listed(listed({'main-index': offer}))
    started = []
    monkeypatch.setattr(dlg, 'start_index_download', lambda o: started.append(o))
    shown = []

    def exec_(box):
        shown.append((box.windowTitle(), box.text(), box.defaultButton().objectName()))
        box.findChild(QPushButton, 'replace index' if answer else 'keep index').click()
        return 0
    monkeypatch.setattr(QMessageBox, 'exec', exec_)
    buttons(dlg)['main-index:repair'].click()
    assert shown == [("Replace the search index?", dc.REPLACE_BUILT_V07, 'keep index')]
    assert started == ([offer] if answer else [])


def test_repair_on_a_downloaded_index_asks_nothing(tmp_path, monkeypatch):
    window = type('Window', (), {'_index_build_running': lambda self: False})()
    dlg = dmg.DataManagerDialog(window, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['main-index'] = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='2026.12.6')
    offer = type('Offer', (), {'version': '2026.12.6', 'bytes': 10, 'download_bytes': 10})()
    dlg._on_listed(listed({'main-index': offer}))
    started = []
    monkeypatch.setattr(dlg, 'start_index_download', lambda o: started.append(o))
    monkeypatch.setattr(dmg, 'QMessageBox', None)          # any question would fail
    buttons(dlg)['main-index:repair'].click()
    assert started == [offer]


def test_the_summary_names_a_new_install_plainly():
    item = du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', current=data_manifest.NOT_INSTALLED,
                         available='1.1.0', state=du.REPLACED)
    headline, lines = du.summarize([item])
    assert headline == "The research data is installed." and lines == ["PGP documents 1.1.0: Installed"]
    item.current = '1.0.0'
    headline, lines = du.summarize([item])
    assert headline.startswith("Research data has been updated") and lines == ["PGP documents 1.1.0: Updated"]


def test_a_run_another_window_started_is_followed_to_its_end(tmp_path, monkeypatch):
    """The first-run window's database run (Codex, PR 254): the rows change with it, and its end
    reads the files again, so nothing stays at Downloading."""
    from PyQt6.QtCore import QObject, pyqtSignal

    class Run(QObject):
        item_changed = pyqtSignal(object)
        finished = pyqtSignal(list)
        from_file = False

        def __init__(self, items):
            super().__init__()
            self.items, self.active = items, True

        def is_active(self):
            return self.active

    item = du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', current=data_manifest.NOT_INSTALLED)
    run = Run([item])
    window = type('Window', (), {'_data_update': run, '_index_build_running': lambda self: False})()
    dlg = dmg.DataManagerDialog(window, data_dir=str(tmp_path))
    inspected = []
    monkeypatch.setattr(dlg, 'start_inspection', lambda deep=None: inspected.append(deep))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    row = [s.name for s in dc.SPECS].index('pgp.db')
    item.state = du.DOWNLOADING
    run.item_changed.emit(item)
    assert dlg.table.item(row, 4).text().startswith("Downloading")
    run.active = False
    item.state = du.REPLACED
    run.finished.emit([item])
    assert inspected == [None]


def test_a_database_download_shows_its_figures_over_a_bar_and_the_buttons_stay_put(tmp_path):
    """Seen 2026-12-07: on each progress tick the buttons were made anew and flickered over the
    first row, and a database's progress was only in a tooltip."""
    from PyQt6.QtCore import QObject, pyqtSignal
    from PyQt6.QtWidgets import QLabel, QProgressBar

    class Run(QObject):
        item_changed = pyqtSignal(object)
        finished = pyqtSignal(list)
        from_file = False

        def __init__(self, items):
            super().__init__()
            self.items = items

        def is_active(self):
            return True

    mb = 1024 * 1024
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['fgp_transcriptions.db'] = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='1', size=5)
    dlg.refresh()
    names = [s.name for s in dc.SPECS]
    fgp = names.index('fgp_transcriptions.db')
    buttons_before = dlg.table.cellWidget(fgp, 5)
    item = du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', state=du.DOWNLOADING, done=5 * mb, total=10 * mb)
    dlg.run = Run([item])
    dlg.refresh()
    pgp = names.index('pgp.db')
    holder = dlg.table.cellWidget(pgp, 4)
    assert holder.findChild(QLabel, 'progress words').text() == "Downloading 50%: 5.0 MB of 10.0 MB"
    assert holder.findChild(QProgressBar, 'progress bar').value() == 500
    assert dlg.table.item(pgp, 4).text() == ""
    item.done = 8 * mb
    dlg.refresh()                                              # a progress tick
    assert dlg.table.cellWidget(pgp, 4) is holder                # updated in place
    assert holder.findChild(QProgressBar, 'progress bar').value() == 800
    assert dlg.table.cellWidget(fgp, 5) is not buttons_before    # the run made it busy: new buttons once
    kept = dlg.table.cellWidget(fgp, 5)
    item.done = 9 * mb
    dlg.refresh()
    assert dlg.table.cellWidget(fgp, 5) is kept                  # the same buttons: not made anew
    dlg.run.from_file = True
    dlg.refresh()
    assert dlg.table.cellWidget(pgp, 4).findChild(QLabel, 'progress words').text() == "Installing from the file: 90%"
    item.state = du.REPLACED
    dlg.refresh()
    assert dlg.table.cellWidget(pgp, 4) is None                  # the bar goes with the download


# ── The letter-level index ──────────────────────────────────────────


def letter_offer(layout=None):
    from shared.passage_index import layout_fingerprint
    return type('Offer', (), {'version': '2026.12.7', 'bytes': 0, 'download_bytes': 3 * 1024 ** 3,
                              'extra': {'layout': layout or layout_fingerprint()}})()


def letter_window(**kw):
    attrs = {'_index_build_running': lambda self: False, '_passage_build_in_flight': False}
    attrs.update(kw)
    return type('Window', (), attrs)()


def letter_row(dlg):
    return [s.name for s in dc.SPECS].index(dc.LETTER_LEVEL_NAME)


def test_the_letter_level_row_offers_its_download_and_starts_it(tmp_path, monkeypatch):
    from desktop import passage_download
    started = []
    monkeypatch.setattr(passage_download, 'start_passage_download', lambda win, offer: started.append(offer))
    dlg = dmg.DataManagerDialog(letter_window(), data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    offer = letter_offer()
    dlg._on_listed(listed({dc.LETTER_LEVEL_NAME: offer}))
    r = letter_row(dlg)
    assert dlg.table.item(r, 0).text() == "Letter-level index"
    assert dlg.table.item(r, 3).text() == "3.0 GB to download" and dlg.table.item(r, 4).text() == "Not installed"
    buttons(dlg)[f'{dc.LETTER_LEVEL_NAME}:download'].click()
    assert started == [offer]


def test_a_letter_level_index_of_another_layout_is_not_offered(tmp_path):
    dlg = dmg.DataManagerDialog(letter_window(), data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg._on_listed(listed({dc.LETTER_LEVEL_NAME: letter_offer(layout={'layout_version': 99})}))
    row = dlg.rows[dc.LETTER_LEVEL_NAME]
    assert row.actions == () and row.offer is None and 'another version of the app' in row.detail


def test_a_letter_level_index_built_here_is_rebuilt_from_its_row(tmp_path, monkeypatch):
    built = []
    win = letter_window(run_passage_index_build=lambda self: built.append(1))
    monkeypatch.setattr(dmg, 'corpus_available', lambda: True)
    dlg = dmg.DataManagerDialog(win, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk[dc.LETTER_LEVEL_NAME] = dc.DiskState(status=dc.INSTALLED, source=dc.BUILT_HERE, size=3 * 1024 ** 3,
                                                  detail="built on this computer")
    dlg.refresh()
    r = letter_row(dlg)
    assert dlg.table.item(r, 2).text() == "built here" and dlg.table.item(r, 3).text() == "3.0 GB"
    buttons(dlg)[f'{dc.LETTER_LEVEL_NAME}:build'].click()
    assert built == [1]
    win._passage_build_in_flight = True                     # while it builds, the row waits
    dlg.refresh()
    row = dlg.rows[dc.LETTER_LEVEL_NAME]
    assert row.actions == () and row.detail == "being built on this computer"


def test_the_letter_level_row_follows_its_download_and_cancels_it(tmp_path, monkeypatch):
    from PyQt6.QtCore import QObject, pyqtSignal
    from PyQt6.QtWidgets import QLabel

    from desktop import passage_download

    class Download(QObject):
        progressed = pyqtSignal(str, object, object)
        finished = pyqtSignal(bool, str)
        stage, done, total = '', 0, 0
        cancelled = 0

        def is_active(self):
            return True

        def cancel(self):
            Download.cancelled += 1

    dl = Download()
    monkeypatch.setattr(passage_download, 'active', lambda win: dl)
    dlg = dmg.DataManagerDialog(letter_window(), data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.refresh()
    r = letter_row(dlg)
    assert dlg.table.item(r, 4).text() == "Downloading"
    mb = 1024 * 1024
    dl.stage, dl.done, dl.total = 'download', 1024 * mb, 1024 * 3 * mb
    dl.progressed.emit(dl.stage, dl.done, dl.total)
    holder = dlg.table.cellWidget(r, 4)
    assert holder.findChild(QLabel, 'progress words').text() == "Downloading 33%: 1.0 GB of 3.0 GB"
    dl.stage = 'install'
    dl.progressed.emit(dl.stage, 0, 0)
    assert dlg.table.item(r, 4).text() == "Putting it in place"
    buttons(dlg)[f'{dc.LETTER_LEVEL_NAME}:cancel'].click()
    assert Download.cancelled == 1
    inspected = []
    monkeypatch.setattr(dlg, 'start_inspection', lambda deep=None: inspected.append(deep))
    dl.finished.emit(True, '')
    assert inspected == [None]


def test_the_letter_level_index_on_disk_reads_downloaded_or_built_here(tmp_path):
    import json

    from shared import passage_package as pp
    live = tmp_path / 'passage_index' / pp.LIVE_DIRNAME
    s = dc.spec(dc.LETTER_LEVEL_NAME)
    assert dc.inspect_artifact(s, index_dir=str(tmp_path)).status == dc.ABSENT
    live.mkdir(parents=True)
    for name in pp.FILES:
        (live / name).write_bytes(b'x' * 10)
    d = dc.inspect_artifact(s, index_dir=str(tmp_path))
    assert (d.status, d.source, d.size) == (dc.INSTALLED, dc.BUILT_HERE, 60)
    (live / pp.SOURCE_FILE).write_text(json.dumps({'source': 'downloaded', 'version': '2026.12.7'}))
    d = dc.inspect_artifact(s, index_dir=str(tmp_path))
    assert (d.source, d.version) == (dc.DOWNLOADED, '2026.12.7')
    assert not dc.missing(dc.LETTER_LEVEL_NAME)              # an index has its own check, never "missing"
