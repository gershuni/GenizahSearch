# -*- coding: utf-8 -*-
"""desktop/first_run_data.py: the first run of an installation that carries no research data.

The disk is a temporary data folder, a temporary program folder and a temporary index folder; the
update list is a ListResult built here; the run, the index download and the modal loop are fakes,
so nothing is downloaded and no window waits for a click.
"""
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMessageBox, QPushButton, QRadioButton, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_manager as dmg  # noqa: E402
from desktop import data_update as du  # noqa: E402
from desktop import first_run_data as fr  # noqa: E402
from desktop import index_download as idl  # noqa: E402
from desktop.index_rebuild_bar import IndexRebuildBar  # noqa: E402
from shared import data_catalog as dc  # noqa: E402
from shared import data_manifest  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.data_manifest import Offer, Part  # noqa: E402

MB = 1024 * 1024
URL = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/"
DATABASES = [s.name for s in dc.recommended_specs(kind=dc.SQLITE)]


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


@pytest.fixture(autouse=True)
def _slot_errors_fail(monkeypatch):
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    yield
    assert not errors, errors


@pytest.fixture
def disk(tmp_path, monkeypatch):
    """An empty data folder, program folder and index folder; no Transcriptions.txt."""
    data, bundle, index = tmp_path / 'data', tmp_path / 'program', tmp_path / 'Index'
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(data))
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(Config, 'INDEX_DIR', str(index))
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'no' / 'Transcriptions.txt'))

    class Disk:
        def put(self, *names, where=bundle):
            for name in names:
                s = dc.spec(name)
                path = where / s.subdir / s.name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'SQLite format 3\x00')

        def put_index(self):
            (index / 'tantivy_db').mkdir(parents=True, exist_ok=True)
            (index / 'tantivy_db' / 'meta.json').write_text('{}')

        def put_all_recommended(self):
            self.put(*DATABASES)
            self.put_index()
    d = Disk()
    d.data, d.bundle, d.index = data, bundle, index
    return d


class Window(QWidget):
    def __init__(self):
        super().__init__()
        self.btn_search = QPushButton()
        self.btn_comp_run = QPushButton()
        self.index_rebuild_bar = IndexRebuildBar()
        self.built = []
        self.closed = []

    def run_indexing(self):
        self.built.append(1)

    def close(self):
        self.closed.append(1)
        return True


def offer(name, download, disk=None):
    s = dc.spec(name)
    part = Part(URL + name, download, 'a' * 64)
    if s.kind == dc.INDEX:
        return Offer(name, s.kind, '1.0', [part], 'zstd', extra={'unpacked_bytes': disk or 3 * download},
                     sequence=3)
    return Offer(name, s.kind, '2.0.0', [part], 'none', bytes=disk or download, sha256='b' * 64, sequence=3)


def every_offer():
    """The index (100 MB, 300 on disk), each database (10 MB, 20 on disk), visual similarity
    (50 MB) and the corpus (30 MB)."""
    offers = {'main-index': offer('main-index', 100 * MB, 300 * MB)}
    offers.update({n: offer(n, 10 * MB, 20 * MB) for n in DATABASES})
    offers['visual_similarity.db'] = offer('visual_similarity.db', 50 * MB, 60 * MB)
    offers[dc.CORPUS_NAME] = offer(dc.CORPUS_NAME, 30 * MB, 90 * MB)
    return offers


def verified(offers=None):
    return dmg.ListResult(data_manifest.VERIFIED, every_offer() if offers is None else offers, sequence=3)


def plenty(folder):
    return 'one volume', 10 ** 15


def box_for(disk, result, index_absent=True, volume=plenty):
    index_absent_now, absent = fr.missing_now(str(disk.data))
    b = fr.FirstRunDialog(Window(), index_absent, absent, data_dir=str(disk.data), volume=volume)
    b._on_listed(result)
    return b


def shown(widget):
    return not widget.isHidden()


# ── Whether the box shows ───────────────────────────────────────────


def recorder():
    boxes = []
    return boxes, boxes.append


def test_nothing_missing_shows_no_box(disk):
    disk.put_all_recommended()
    boxes, run = recorder()
    win = Window()
    assert fr.offer_setup(win, run_box=run) is None and boxes == []
    assert win.btn_search.isEnabled() and win.btn_search.toolTip() == ''


def test_only_visual_similarity_missing_shows_no_box(disk):
    disk.put_all_recommended()
    assert dc.missing('visual_similarity.db') and dc.missing(dc.CORPUS_NAME)
    boxes, run = recorder()
    assert fr.offer_setup(Window(), run_box=run) is None and boxes == []


def test_an_upgraded_install_with_old_copies_in_the_program_folder_shows_no_box(disk):
    """The copies an earlier installer left in the program's folder count as there."""
    disk.put(*DATABASES, where=disk.bundle)
    disk.put_index()
    boxes, run = recorder()
    assert fr.offer_setup(Window(), run_box=run) is None and boxes == []


def test_no_index_turns_search_off_and_shows_the_box(disk):
    disk.put(*DATABASES)
    boxes, run = recorder()
    win = Window()
    assert fr.offer_setup(win, run_box=run) == fr.LATER
    assert len(boxes) == 1 and boxes[0].index_absent and boxes[0].absent == []
    assert not win.btn_search.isEnabled() and not win.btn_comp_run.isEnabled()
    assert 'no search index' in win.btn_search.toolTip()
    assert 'no search index' in win.index_rebuild_bar.lbl_msg.text()
    assert boxes[0].dont_ask.isHidden()                       # while the index is missing, always asked


def test_a_missing_database_shows_the_box_until_do_not_ask_again(disk):
    disk.put_index()
    disk.put(*[n for n in DATABASES if n != 'pgp.db'])
    boxes, _ = recorder()

    def tick_and_later(box):
        boxes.append(box)
        assert not box.dont_ask.isHidden()
        box.dont_ask.setChecked(True)
        box.btn_later.click()
    win = Window()
    assert fr.offer_setup(win, run_box=tick_and_later) == fr.LATER
    assert boxes[0].absent == ['pgp.db'] and not boxes[0].index_absent
    assert win.btn_search.isEnabled()                          # the index is there: Search stays on
    assert genizah_core.load_app_config().get(fr.DECLINED_KEY) is True
    assert fr.offer_setup(win, run_box=boxes.append) is None and len(boxes) == 1


def test_do_not_ask_again_does_not_hide_a_missing_index(disk):
    genizah_core.save_app_config({fr.DECLINED_KEY: True})
    boxes, run = recorder()
    assert fr.offer_setup(Window(), run_box=run) == fr.LATER and len(boxes) == 1


def test_constructing_the_box_starts_nothing_and_the_modal_path_reads_the_list_first(disk, monkeypatch):
    started, shown_modal = [], []
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: started.append(self.fresh))
    fr.FirstRunDialog(Window(), True, DATABASES, data_dir=str(disk.data))
    assert started == []
    monkeypatch.setattr(fr.FirstRunDialog, 'exec', lambda self: shown_modal.append(list(started)) or 0)
    assert fr.offer_setup(Window()) == fr.LATER
    assert shown_modal == [[False]]                            # the list is being read as the box shows


# ── The verified list ───────────────────────────────────────────────


def test_the_box_lists_every_missing_item_with_the_recommended_ones_ticked(disk):
    b = box_for(disk, verified())
    assert [it.name for it in b.items] == [s.name for s in dc.SPECS]       # all missing, all offered
    ticked = {n for n, c in b.checks.items() if c.isChecked()}
    assert ticked == {s.name for s in dc.recommended_specs()}
    assert not b.checks['visual_similarity.db'].isChecked()
    assert dc.CORPUS_NAME not in b.checks              # the index row's second way, not a row of its own
    size = b.findChild(QWidget, 'size:main-index').text()
    assert size == "100.0 MB to download, 300.0 MB on disk"


def test_the_download_button_shows_the_sum_of_the_ticked_offers_and_follows_the_ticks(disk):
    b = box_for(disk, verified())
    recommended = 100 + 10 * len(DATABASES)
    assert b.btn_download.text() == f"Download ({recommended:.1f} MB)" and b.btn_download.isEnabled()
    assert b.total.text() == (f"In all: {recommended:.1f} MB to download, about "
                              f"{300 + 20 * len(DATABASES):.1f} MB on disk.")
    b.checks['visual_similarity.db'].setChecked(True)
    assert b.btn_download.text() == f"Download ({recommended + 50:.1f} MB)"
    b.checks['main-index'].setChecked(False)
    assert b.btn_download.text() == f"Download ({recommended + 50 - 100:.1f} MB)"


def test_unticking_everything_disables_download(disk):
    b = box_for(disk, verified())
    for c in b.checks.values():
        c.setChecked(False)
    assert not b.btn_download.isEnabled() and b.btn_download.text() == "Download"
    assert b.total.isHidden()


def test_only_missing_items_are_listed_and_one_not_offered_is_named(disk):
    disk.put(*[n for n in DATABASES if n not in ('pgp.db', 'fgp_transcriptions.db')])
    disk.put_index()
    offers = every_offer()
    del offers['fgp_transcriptions.db']                       # not published, or not for this version
    b = box_for(disk, verified(offers), index_absent=False)
    assert [it.name for it in b.items] == ['pgp.db', 'visual_similarity.db', dc.CORPUS_NAME]
    assert shown(b.not_offered_label)
    assert b.not_offered_label.text() == "The update list does not offer these now: FGP transcriptions."
    assert b.btn_download.text() == "Download (10.0 MB)"


def test_the_corpus_beside_the_program_is_not_offered(disk, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, verified())
    assert dc.CORPUS_NAME not in [it.name for it in b.items]


def test_too_little_disk_disables_download_with_the_sentence(disk):
    b = box_for(disk, verified(), volume=lambda folder: ('one volume', 10 * MB))
    assert not b.btn_download.isEnabled() and shown(b.disk_label)
    assert b.disk_label.text().startswith("Not enough disk space: ") and b.disk_label.text().endswith(
        " needed, 10.0 MB free.")
    for c in b.checks.values():                                # nothing ticked: nothing to check
        c.setChecked(False)
    assert b.disk_label.isHidden()


def test_the_disk_check_counts_each_volume_on_its_own(disk):
    """The index (100 + 300 MB + 512 MB margin) on one volume, the databases on another."""
    volumes = {str(disk.data): ('data volume', 10 ** 15)}

    def volume(folder):
        return volumes.get(folder, ('index volume', 900 * MB))
    b = box_for(disk, verified(), volume=volume)
    assert not b.btn_download.isEnabled() and "900.0 MB free" in b.disk_label.text()
    b.checks['main-index'].setChecked(False)
    assert b.btn_download.isEnabled() and b.disk_label.isHidden()


@pytest.mark.parametrize('status, detail, words', [
    (data_manifest.UNVERIFIED, 'no-key', 'no key to verify the update list'),
    (data_manifest.UNAVAILABLE, 'the release has no signed update list', 'unavailable right now'),
    (data_manifest.RATE_LIMITED, 'GitHub API rate limit reached (HTTP 403)', 'limiting requests'),
])
def test_a_list_that_cannot_be_used_offers_no_download_and_says_why(disk, status, detail, words):
    from shared import data_signing
    detail = data_signing.NO_KEY_PINNED if detail == 'no-key' else detail
    b = box_for(disk, dmg.ListResult(status, detail=detail))
    assert words in b.status.text()
    assert b.btn_download.isHidden() and b.btn_manage.isHidden() and b.items_box.isHidden()
    assert shown(b.btn_later) and shown(b.btn_retry)
    assert b.btn_build.isHidden()                             # no Transcriptions.txt here
    assert shown(b.btn_from_file)                             # an offline data pack, picked by the user
    assert shown(b.offline_hint) and 'https://github.com/gershuni/GenizahSearch/releases' in b.offline_hint.text()
    assert b.offline_hint.text().startswith("On another computer, download the offline data pack from ")


def test_install_from_file_is_there_while_the_list_is_read_and_opens_the_pack_window(disk, monkeypatch):
    from desktop import offline_pack
    assert fr.INSTALL_FROM_FILE is offline_pack.install_from_file
    b = fr.FirstRunDialog(Window(), True, DATABASES, data_dir=str(disk.data))
    assert shown(b.btn_from_file) and b.offline_hint.isHidden()   # an offline computer need not wait
    opened = []
    monkeypatch.setattr(fr, 'INSTALL_FROM_FILE', lambda win: opened.append(win))
    b.btn_from_file.click()
    assert fr.act(b.win, b) == fr.FROM_FILE and opened == [b.win]


def test_the_reason_is_hebrew_in_a_hebrew_window(disk, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    b = box_for(disk, dmg.ListResult(data_manifest.UNAVAILABLE, detail='x'))
    assert b.status.text() == "רשימת העדכונים אינה זמינה כרגע; נסו מאוחר יותר. הנתונים המותקנים לא השתנו."
    assert b.btn_later.text() == "מאוחר יותר" and b.btn_retry.text() == "נסה שוב"
    assert b.windowTitle() == "הגדרת נתוני המחקר"
    assert b.heading.text() == "אינדקס החיפוש ומאגרי המחקר עדיין אינם במחשב זה."


def test_build_shows_when_transcriptions_txt_is_here_and_runs_the_window_build(disk, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, dmg.ListResult(data_manifest.FAILED, detail='offline'))
    assert shown(b.btn_build)
    b.btn_build.click()
    assert fr.act(b.win, b) == fr.BUILD and b.win.built == [1]


def test_try_again_reads_the_list_anew(disk, monkeypatch):
    started = []
    monkeypatch.setattr(dmg.ListThread, 'start', lambda self: started.append(self.fresh))
    b = box_for(disk, dmg.ListResult(data_manifest.FAILED, detail='offline'))
    b.btn_retry.click()
    assert started == [True] and b.list_result is None and b.status.text() == "Reading the update list..."


# ── After the box ───────────────────────────────────────────────────


class FakeRun(QObject):
    finished = pyqtSignal(list)
    item_changed = pyqtSignal(object)
    made = []

    def __init__(self, parent, updates, data_dir=None, **kw):
        super().__init__()
        self.updates = updates
        self.items = [du.UpdateItem.from_dict(u) for u in updates]
        self.started = self.ended = False
        FakeRun.made.append(self)

    def start(self):
        self.started = True

    def is_active(self):
        return self.started and not self.ended

    def end(self, states=None):
        self.ended = True
        for item in self.items:
            item.state = (states or {}).get(item.name, du.REPLACED)
        self.finished.emit(self.items)


class FakeDownload(QObject):
    finished = pyqtSignal(bool, str)

    def __init__(self, offer):
        super().__init__()
        self.offer = offer
        self.ended = False

    def is_active(self):
        return not self.ended

    def end(self, installed=True):
        self.ended = True
        self.finished.emit(installed, '')


@pytest.fixture
def fakes(monkeypatch):
    FakeRun.made = []
    downloads = []

    def start_index_download(win, offer, **kw):
        dl = FakeDownload(offer)
        downloads.append(dl)
        return dl
    monkeypatch.setattr(dmg.data_update, 'DataUpdateRun', FakeRun)
    monkeypatch.setattr(idl, 'start_index_download', start_index_download)
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_inspection', lambda self, deep=None: None)
    listed = []
    monkeypatch.setattr(dmg.DataManagerDialog, 'start_list', lambda self, fresh=False: listed.append(fresh))
    restarts = []
    monkeypatch.setattr(fr, 'offer_restart', lambda win, parent=None, ask=None: restarts.append(parent) or False)
    return FakeRun.made, downloads, listed, restarts


def test_download_starts_one_run_with_the_ticked_databases_and_one_index_download(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.checks['visual_similarity.db'].setChecked(True)         # a non-recommended item ticked
    b.btn_download.click()
    assert b.choice == fr.DOWNLOAD
    assert fr.act(b.win, b) == fr.DOWNLOAD
    assert len(runs) == 1 and len(downloads) == 1 and listed == []    # the list is not read twice
    assert [u['name'] for u in runs[0].updates] == [s.name for s in dc.SPECS if s.kind == dc.SQLITE]
    assert all(u['current'] == 'not installed' for u in runs[0].updates)
    assert downloads[0].offer.name == 'main-index'
    manager = b.win._data_manager
    assert manager.list_result is b.list_result and b.win._data_update is runs[0]
    b.win._data_manager.reject()


def test_the_restart_question_comes_after_both_have_ended_and_a_missing_database_is_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    assert restarts == []                                     # the index is still downloading
    downloads[0].end(installed=True)
    assert restarts == [b.win._data_manager]
    b.win._data_manager.reject()


def test_no_restart_question_when_only_the_index_was_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end({n: du.FAILED for n in DATABASES})
    downloads[0].end(installed=True)
    assert restarts == []
    b.win._data_manager.reject()


def test_no_restart_question_when_nothing_that_was_missing_was_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    disk.put_index()
    b = box_for(disk, verified(), index_absent=False)
    for name in b.checks:
        b.checks[name].setChecked(name == 'pgp.db')
    b.btn_download.click()
    disk.put('pgp.db')                                        # there by the time the run starts
    fr.act(b.win, b)
    assert len(runs) == 1 and downloads == []
    runs[0].end()
    assert restarts == []
    b.win._data_manager.reject()


def test_later_starts_nothing(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_later.click()
    assert fr.act(b.win, b) == fr.LATER
    assert runs == [] and downloads == [] and getattr(b.win, '_data_manager', None) is None


def test_closing_the_box_is_later(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.reject()
    assert fr.act(b.win, b) == fr.LATER and runs == [] and downloads == []


def test_choose_in_the_data_manager_hands_over_the_list(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_manage.click()
    assert fr.act(b.win, b) == fr.MANAGE
    manager = b.win._data_manager
    assert manager.list_result is b.list_result and listed == [] and runs == [] and downloads == []
    assert dc.DOWNLOAD in manager.rows['pgp.db'].actions
    manager.reject()


def test_the_restart_question_restarts_as_the_language_change_does(monkeypatch):
    requested, warned = [], []
    monkeypatch.setattr(fr, 'relaunch_looks_possible', lambda: True)
    monkeypatch.setattr(fr, 'request_restart', lambda: requested.append(1))
    win = Window()
    asked = []
    assert fr.offer_restart(win, ask=lambda t: asked.append(t) or True)
    assert requested == [1] and win.closed == [1] and 'Catalog mode' in asked[0]
    assert not fr.offer_restart(win, ask=lambda t: False) and requested == [1]
    monkeypatch.setattr(fr, 'relaunch_looks_possible', lambda: False)
    monkeypatch.setattr(QMessageBox, 'warning', lambda *a: warned.append(a[2]))
    assert not fr.offer_restart(win, ask=lambda t: True)
    assert requested == [1] and win.closed == [1] and 'next time you start it' in warned[0]


def test_after_install_asks_only_for_a_database(monkeypatch):
    asked = []
    monkeypatch.setattr(fr, 'offer_restart', lambda win, parent=None, ask=None: asked.append(1) or True)
    assert not fr.after_install(None, ['main-index']) and asked == []
    assert fr.after_install(None, ['main-index', 'catalog_text.db']) and asked == [1]


def test_the_index_question_at_startup_is_the_first_run_box(monkeypatch):
    calls = []
    monkeypatch.setattr(fr, 'offer_setup', lambda win: calls.append(win) or fr.LATER)
    assert idl.offer_index_setup('the window') == fr.LATER and calls == ['the window']


# ── Building the index here (a slow connection) ─────────────────────


LRI, PDI = "⁦", "⁩"


def test_build_here_is_the_index_rows_second_way_with_download_chosen(disk):
    b = box_for(disk, verified())
    assert shown(b.radio_download) and shown(b.radio_build) and shown(b.build_note)
    assert b.radio_download.isChecked() and not b.radio_build.isChecked() and not b.building()
    assert b.radio_download.text() == "Download the search index (100.0 MB)"
    assert b.radio_build.text() == ("Slow connection? Download the transcriptions (30.0 MB) and build the index "
                                    "on this computer")
    assert b.build_note.text() == "The build starts when the download ends; it takes a while and keeps the " \
                                  "processor busy."
    assert dc.CORPUS_NAME not in b.checks and b.findChild(QWidget, f"item:{dc.CORPUS_NAME}") is None


@pytest.mark.parametrize('case', ['index here', 'no transcriptions offer', 'no index offer'])
def test_build_here_is_offered_only_when_the_index_is_missing_and_both_are_offered(disk, case):
    offers = every_offer()
    if case == 'index here':
        disk.put_index()
    elif case == 'no transcriptions offer':
        del offers[dc.CORPUS_NAME]
    else:
        del offers['main-index']
    b = box_for(disk, verified(offers), index_absent=case != 'index here')
    assert b.radio_build is None and b.findChild(QRadioButton) is None and not b.building()
    if case != 'no transcriptions offer':
        assert not b.checks[dc.CORPUS_NAME].isChecked()        # its own row, unticked, as before


def test_build_here_is_not_offered_when_transcriptions_txt_is_here(disk, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, verified())
    assert b.radio_build is None and b.findChild(QRadioButton) is None
    assert b.checks['main-index'].isChecked()
    assert b.btn_download.text() == f"Download ({100 + 10 * len(DATABASES):.1f} MB)"


def test_choosing_build_here_changes_the_download_size_and_the_in_all_line(disk):
    """The transcriptions (30 MB, 90 on disk) in place of the index's download; the built index
    still takes its 300 MB on disk."""
    n = len(DATABASES)
    b = box_for(disk, verified())
    b.radio_build.setChecked(True)
    assert b.building()
    assert b.btn_download.text() == f"Download ({10 * n + 30:.1f} MB)" and b.btn_download.isEnabled()
    assert b.total.text() == f"In all: {10 * n + 30:.1f} MB to download, about {20 * n + 90 + 300:.1f} MB on disk."
    assert b.findChild(QWidget, 'size:main-index').text() == "30.0 MB to download, 390.0 MB on disk"
    b.radio_download.setChecked(True)
    assert b.btn_download.text() == f"Download ({10 * n + 100:.1f} MB)"
    assert b.findChild(QWidget, 'size:main-index').text() == "100.0 MB to download, 300.0 MB on disk"


def test_unticking_the_index_turns_its_two_ways_off(disk):
    b = box_for(disk, verified())
    b.radio_build.setChecked(True)
    b.checks['main-index'].setChecked(False)
    assert not b.radio_build.isEnabled() and not b.radio_download.isEnabled() and not b.building()
    assert b.selected() == DATABASES
    assert b.btn_download.text() == f"Download ({10 * len(DATABASES):.1f} MB)"


def test_the_disk_check_for_build_here_counts_the_built_index_and_the_transcriptions(disk):
    """The index volume: the download needs 100 + 300 + 512 MB, the build 300 + 512 MB (the built
    size and the margin). The data volume: the transcriptions' 90 + 50 MB beside the databases'."""
    free = {'index volume': 850 * MB}

    def volume(folder):
        key = 'data volume' if folder == str(disk.data) else 'index volume'
        return key, free.get(key, 10 ** 15)
    b = box_for(disk, verified(), volume=volume)
    assert b.disk_label.text() == "Not enough disk space: 912.0 MB needed, 850.0 MB free."
    b.radio_build.setChecked(True)
    assert b.disk_label.isHidden() and b.btn_download.isEnabled()
    free['index volume'] = 800 * MB
    b.refresh()
    assert b.disk_label.text() == "Not enough disk space: 812.0 MB needed, 800.0 MB free."
    assert not b.btn_download.isEnabled()
    free.update({'index volume': 10 ** 15, 'data volume': len(DATABASES) * (20 + 50) * MB})
    b.refresh()
    assert not b.btn_download.isEnabled() and " needed, " in b.disk_label.text()     # + 90 + 50 MB
    b.radio_download.setChecked(True)
    assert b.btn_download.isEnabled() and b.disk_label.isHidden()


def test_download_with_build_here_installs_the_databases_and_the_transcriptions_and_no_index(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.radio_build.setChecked(True)
    b.btn_download.click()
    assert fr.act(b.win, b) == fr.DOWNLOAD
    assert len(runs) == 1 and downloads == [] and listed == []
    assert [u['name'] for u in runs[0].updates] == DATABASES + [dc.CORPUS_NAME]
    assert b.win.built == []                                  # not before the transcriptions are in
    b.win._data_manager.reject()


def test_the_build_starts_once_when_the_transcriptions_are_in_with_a_note_not_the_restart_question(
        disk, fakes, monkeypatch):
    """A restart during the build would wait for all of it (the close waits, with no Cancel): the
    databases that went in get a note that the parts read at start come with the next start."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    notes = []
    real = fr.after_download
    monkeypatch.setattr(fr, 'after_download', lambda win, installed, build, parent=None: real(
        win, installed, build, parent=parent, inform=lambda t: notes.append((list(win.built), t))))
    b.radio_build.setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    assert b.win.built == [1] and restarts == []
    assert len(notes) == 1 and notes[0][0] == [1] and "next time you start" in notes[0][1]
    b.win._data_manager.install_ended.emit([dc.CORPUS_NAME])          # a later end reaches nothing
    assert b.win.built == [1] and len(notes) == 1
    b.win._data_manager.reject()


def test_no_build_when_the_transcriptions_could_not_be_downloaded(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.radio_build.setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end({dc.CORPUS_NAME: du.FAILED})
    assert b.win.built == [] and restarts == [b.win._data_manager]     # the databases still ask
    b.win._data_manager.reject()


def test_build_here_with_every_database_here_asks_no_restart(disk, fakes):
    """The transcriptions are read by the build, not at startup: their arrival asks no restart."""
    runs, downloads, listed, restarts = fakes
    disk.put(*DATABASES)
    b = box_for(disk, verified())
    b.radio_build.setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    assert [u['name'] for u in runs[0].updates] == [dc.CORPUS_NAME] and downloads == []
    runs[0].end()
    assert b.win.built == [1] and restarts == []
    b.win._data_manager.reject()


def test_the_two_ways_are_hebrew_with_their_sizes_isolated(disk, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    b = box_for(disk, verified())
    assert b.radio_download.text() == f"הורד את אינדקס החיפוש ({LRI}100.0 MB{PDI})"
    assert b.radio_build.text() == f"חיבור איטי? הורד את התעתיקים ({LRI}30.0 MB{PDI}) ובנה את האינדקס במחשב זה"
    assert b.build_note.text() == "הבנייה תתחיל כשההורדה תסתיים; היא אורכת זמן ומעסיקה את המעבד."
    b.radio_build.setChecked(True)
    assert b.findChild(QWidget, 'size:main-index').text() == f"{LRI}30.0 MB{PDI} להורדה, {LRI}390.0 MB{PDI} בכונן"
