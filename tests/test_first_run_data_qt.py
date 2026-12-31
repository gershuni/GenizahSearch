# -*- coding: utf-8 -*-
"""desktop/first_run_data.py: the first run of an installation that carries no research data.

The disk is a temporary data folder, a temporary program folder and a temporary index folder; the
update list is a ListResult built here; the run, the index download and the modal loop are fakes,
so nothing is downloaded and no window waits for a click.
"""
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QObject, Qt, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QMessageBox, QPushButton, QRadioButton, QWidget  # noqa: E402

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
DATABASES = [s.name for s in dc.SPECS if s.kind == dc.SQLITE and s.with_the_databases]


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
    monkeypatch.setattr(Config, 'PASSAGE_INDEX_DIR', str(index / 'passage_index'))   # not this computer's
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'no' / 'Transcriptions.txt'))
    # No drive letter, as on Linux, so the red line reads the same on Windows (where tmp_path is
    # on C:); the tests about the drive give it one.
    monkeypatch.setattr(fr, 'drive_letter', lambda folder: '')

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
    if s.kind == dc.PASSAGE:
        from shared.passage_index import layout_fingerprint
        return Offer(name, s.kind, '1.0', [part], 'zstd', sequence=3,
                     extra={'unpacked_bytes': disk or 2 * download, 'layout': layout_fingerprint()})
    return Offer(name, s.kind, '2.0.0', [part], 'none', bytes=disk or download, sha256='b' * 64, sequence=3)


def every_offer(letter=False):
    """The index (100 MB, 300 on disk), each database (10 MB, 20 on disk), visual similarity
    (50 MB) and the corpus (30 MB); with ``letter``, the letter-level index too (60 MB, 120 on
    disk). Without it, the list as published before the letter-level index was."""
    offers = {'main-index': offer('main-index', 100 * MB, 300 * MB)}
    if letter:
        offers[dc.LETTER_LEVEL_NAME] = offer(dc.LETTER_LEVEL_NAME, 60 * MB, 120 * MB)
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


@pytest.mark.parametrize('answer', [{}, {fr.DECLINED_NAMES_KEY: ['catalog_text.db', 'pgp.db']}])
def test_a_database_added_by_a_later_version_is_offered_after_do_not_ask_again(disk, answer):
    """The answer was about the databases offered then: up to 12.7.0 it was kept without their names."""
    disk.put_index()
    disk.put(*[n for n in DATABASES if n not in ('pgp.db', 'readings.db', 'word_positions.db')])
    genizah_core.save_app_config({fr.DECLINED_KEY: True, **answer})
    boxes = []

    def tick_and_later(box):
        boxes.append(box)
        box.dont_ask.setChecked(True)
        box.btn_later.click()
    assert fr.offer_setup(Window(), run_box=tick_and_later) == fr.LATER
    assert set(boxes[0].absent) == {'pgp.db', 'readings.db', 'word_positions.db'}
    assert fr.offer_setup(Window(), run_box=boxes.append) is None and len(boxes) == 1     # now about these too
    assert {'pgp.db', 'readings.db', 'word_positions.db'} <= fr.declined_names(genizah_core.load_app_config())


def test_do_not_ask_again_holds_for_the_databases_it_was_about(disk):
    disk.put_index()
    disk.put(*[n for n in DATABASES if n != 'pgp.db'])
    genizah_core.save_app_config({fr.DECLINED_KEY: True})
    assert fr.offer_setup(Window(), run_box=lambda box: pytest.fail('asked again')) is None
    genizah_core.save_app_config({fr.DECLINED_KEY: False})       # Settings, Ask again
    boxes, run = recorder()
    assert fr.offer_setup(Window(), run_box=run) == fr.LATER and len(boxes) == 1


def test_two_missing_databases_go_by_their_names():
    assert fr.part_label(fr.DATABASES, ['readings.db', 'word_positions.db']) == \
        'New automatic readings (MiDRASH-Dicta), Word places on the images'
    assert fr.part_label(fr.DATABASES, ['pgp.db', 'readings.db', 'word_positions.db']) == 'Research databases (3)'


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


def at_startup(disk, monkeypatch, result, missing=('word_positions.db',), after_ms=1):
    """``offer_setup`` as the app calls it, with *result* read after *after_ms*: its answer and the windows shown."""
    from PyQt6.QtCore import QTimer
    disk.put_index()
    disk.put(*[n for n in DATABASES if n not in missing])
    opened = []
    monkeypatch.setattr(dmg.ListThread, 'start',
                        lambda self: QTimer.singleShot(after_ms, lambda: self.listed.emit(result)))
    monkeypatch.setattr(fr.FirstRunDialog, 'exec', lambda self: opened.append(self) or 0)
    return fr.offer_setup(Window(), volume=plenty), opened


def without(*names):
    return {n: o for n, o in every_offer().items() if n not in names}


def test_a_list_that_offers_none_of_the_missing_databases_opens_no_window(disk, monkeypatch):
    """It offers the transcriptions file and visual similarity, which nobody is asked about."""
    answer, opened = at_startup(disk, monkeypatch, verified(without('word_positions.db')))
    assert answer is None and opened == []
    assert not genizah_core.load_app_config().get(fr.DECLINED_KEY)      # asked again at the next start


def test_a_list_that_offers_one_of_the_missing_databases_opens_the_window_already_filled(disk, monkeypatch):
    answer, (box,) = at_startup(disk, monkeypatch, verified(without('word_positions.db')),
                                missing=('word_positions.db', 'pgp.db'))
    assert answer == fr.LATER and box.selected() == ['pgp.db'] and 'word_positions.db' in box.not_offered


def test_a_list_that_could_not_be_read_opens_the_window_which_says_why(disk, monkeypatch):
    answer, (box,) = at_startup(disk, monkeypatch, dmg.ListResult(data_manifest.FAILED, detail='offline'))
    assert answer == fr.LATER and shown(box.btn_retry) and shown(box.status)


def test_a_slow_list_does_not_hold_the_start(disk, monkeypatch):
    monkeypatch.setattr(fr, 'LIST_WAIT_MS', 30)
    answer, (box,) = at_startup(disk, monkeypatch, verified(), after_ms=60_000)
    assert answer == fr.LATER and box.list_result is None


def test_asked_for_from_the_bar_the_window_opens_and_says_that_nothing_is_offered(disk, monkeypatch):
    disk.put_index()
    disk.put(*[n for n in DATABASES if n != 'word_positions.db'])
    box = []
    assert fr.reopen_setup(Window(), run_box=box.append) == fr.LATER
    box[0]._on_listed(verified({dc.CORPUS_NAME: offer(dc.CORPUS_NAME, 30 * MB, 90 * MB)}))
    assert box[0].items == [] and not shown(box[0].items_box)           # no "0.0 MB to download"
    assert box[0].status.text() == "The update list offers none of the missing data now."


# ── The verified list ───────────────────────────────────────────────


def test_the_box_lists_every_missing_item_with_the_recommended_ones_ticked(disk):
    b = box_for(disk, verified())
    # All missing, all offered but the letter-level index, which this list does not carry yet.
    assert [it.name for it in b.items] == [s.name for s in dc.SPECS if s.kind != dc.PASSAGE]
    ticked = {n for n, c in b.checks.items() if c.isChecked()}
    assert ticked == {'main-index', *DATABASES}
    assert not b.checks['visual_similarity.db'].isChecked()
    # The transcriptions sit with the indexes, unticked: not needed while the index is downloaded.
    assert not b.checks[dc.CORPUS_NAME].isChecked() and b.checks[dc.CORPUS_NAME].text() == "MiDRASH transcriptions file"
    assert b.corpus_caption.text() == ("Not needed: the search index will be downloaded. Useful if you ever want "
                                       "to rebuild it.")
    # The recommended databases come under one tickbox; each has its own, shown on request.
    assert b.db_group.text() == f"Research databases ({len(DATABASES)})" and b.db_group.isChecked()
    assert len({id(b.checks[n]) for n in DATABASES}) == len(DATABASES)
    assert b.checks['pgp.db'].text() == "PGP documents"
    assert b.checks['visual_similarity.db'].text() == "Visual similarity: Similar-looking fragments (join suggestions)"
    assert b.findChild(QWidget, 'size:main-index').text() == "100.0 MB"
    assert b.findChild(QWidget, 'size:databases').text() == f"{10 * len(DATABASES):.1f} MB"
    assert b.findChild(QWidget, 'line').text() == (
        f"{100 + 10 * len(DATABASES):.1f} MB to download, about {300 + 20 * len(DATABASES):.1f} MB on disk")
    assert shown(b.build_note) and b.build_note.text().startswith("Slow connection? Leave an index out")


def test_the_window_fits_its_content_with_no_empty_space_above_the_buttons(disk):
    """The window grew to its layout's size hint when the list arrived -- the wrapped lines
    measured at a narrow width, about twice the height they need -- and never shrank, so the
    space between the choice and the buttons stayed empty (2026-12-07, owner's clean-machine test).
    Now it fits its content each time the content changes, and again when Qt has laid out new
    rows: opening the databases' list grows it, hiding the list shrinks it back."""
    _index_absent, absent = fr.missing_now(str(disk.data))
    b = fr.FirstRunDialog(Window(), True, absent, data_dir=str(disk.data), volume=plenty)
    b.show()                                                   # shown while the list is read, as at startup

    def empty():
        # Until the fit has settled: one more pass when a wrapped line (the items the list does not
        # offer) is laid out late, never an endless one (test_..._does_not_keep_fitting_itself_while_idle).
        for n in range(10):
            QApplication.processEvents()
            if n >= 2 and not b._fit_pending:
                break
        return b.height() - b.layout().totalHeightForWidth(b.width())

    assert empty() == 0
    b._on_listed(verified())
    assert empty() == 0
    folded = b.height()
    b.toggle_databases()
    assert empty() == 0 and b.height() > folded
    b.toggle_databases()
    assert empty() == 0 and b.height() == folded
    b.checks['main-index'].setChecked(False)                  # the transcriptions' line grows a sentence
    assert empty() == 0
    b.open_offline()
    assert empty() == 0
    b.close()


def test_the_window_does_not_keep_fitting_itself_while_idle(disk):
    """Codex on #260: answering every layout request with a fit, when the fit's own invalidation
    posts one, kept the window re-fitting about 2,500 times a second while idle."""
    import time
    b = box_for(disk, verified())
    b.show()
    for _ in range(5):
        QApplication.processEvents()
    fits = []
    real = b._fit_height
    b._fit_height = lambda: fits.append(1) or real()
    end = time.monotonic() + 0.3
    while time.monotonic() < end:
        QApplication.processEvents()
    assert len(fits) <= 1
    b.close()


def test_the_window_is_as_wide_as_its_widest_row_needs(disk, monkeypatch):
    """When the list cannot be read and Transcriptions.txt is here, the footer holds the
    install-from-file link and three buttons: wider than 640 with larger fonts. The window's
    least width is what its rows need, so no button is squeezed (Codex on #257; the fixed
    640 overrode the layout's own minimum before as well)."""
    monkeypatch.setattr(dmg, 'corpus_available', lambda: True)
    _index_absent, absent = fr.missing_now(str(disk.data))
    b = fr.FirstRunDialog(Window(), True, absent, data_dir=str(disk.data), volume=plenty)
    font = b.font()
    font.setPointSizeF(font.pointSizeF() * 2)                 # a larger system font
    b.setFont(font)
    b.show()
    b._on_listed(dmg.ListResult(data_manifest.FAILED, detail='network unreachable'))
    QApplication.processEvents()
    QApplication.processEvents()
    assert shown(b.btn_build) and shown(b.btn_retry) and shown(b.btn_later) and shown(b.btn_from_file)
    needed = b.layout().totalMinimumSize().width()
    assert needed > fr.MIN_WIDTH                               # the case the fix is for
    assert b.minimumWidth() >= needed and b.width() >= needed
    assert b.height() == b.layout().totalHeightForWidth(b.width())   # and still no empty space
    b.close()


def test_the_download_button_shows_the_sum_of_the_ticked_offers_and_follows_the_ticks(disk):
    b = box_for(disk, verified())
    recommended = 100 + 10 * len(DATABASES)
    assert b.btn_download.text() == f"Download ({recommended:.1f} MB)" and b.btn_download.isEnabled()
    b.checks['visual_similarity.db'].setChecked(True)
    assert b.btn_download.text() == f"Download ({recommended + 50:.1f} MB)"
    assert b.findChild(QWidget, 'line').text().startswith(f"{recommended + 50:.1f} MB to download")
    b.db_group.click()                                         # the databases' tickbox: every one out
    assert b.selected() == ['main-index', 'visual_similarity.db']


def test_unticking_everything_disables_download(disk):
    b = box_for(disk, verified())
    for c in b.checks.values():
        c.setChecked(False)
    assert not b.btn_download.isEnabled() and b.btn_download.text() == "Download"
    assert b.findChild(QWidget, 'line').text() == "0.0 MB to download, about 0.0 MB on disk"
    # The search index left out, the transcriptions unticked: nothing is built, and the line says so.
    assert b.builds() == [] and b.corpus_caption.text().endswith(
        "Without it, nothing is built now; you can set it up later.")


def test_only_missing_items_are_listed_and_one_not_offered_is_named(disk):
    disk.put(*[n for n in DATABASES if n not in ('pgp.db', 'fgp_transcriptions.db')])
    disk.put_index()
    offers = every_offer()
    del offers['fgp_transcriptions.db']                       # not published, or not for this version
    b = box_for(disk, verified(offers), index_absent=False)
    assert [it.name for it in b.items] == ['pgp.db', 'visual_similarity.db']     # no index to build: no transcriptions
    assert shown(b.not_offered_label)
    assert b.not_offered_label.text() == ("The update list does not offer these now: Letter-level index, "
                                          "FGP transcriptions.")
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
    assert b.btn_download.isHidden() and b.items_box.isHidden()
    assert shown(b.btn_later) and shown(b.btn_retry)
    assert b.btn_build.isHidden()                             # no Transcriptions.txt here
    assert shown(b.btn_from_file) and b.btn_from_file.text() == "No internet on this computer?"


def test_a_lookup_without_a_network_shows_a_plain_sentence_and_logs_the_error(disk, monkeypatch, caplog):
    """No network: the window says so in a sentence of its own, in either language. The HTTP
    library's exception stays in the result's detail and goes to the log, never on screen (it was
    appended in parentheses: "release lookup failed: HTTPSConnectionPool(...)")."""
    import logging
    import re

    import requests

    from tests.data_release_fakes import new_key
    raw = ("HTTPSConnectionPool(host='api.github.com', port=443): Max retries exceeded with url: "
           "/repos/gershuni/GenizahSearch/releases/tags/data-latest (Caused by ProxyError('Unable to "
           "connect to proxy', NewConnectionError('[WinError 10061] No connection could be made')))")

    def get(url, **kw):
        raise requests.exceptions.ProxyError(raw)
    _, _, keys = new_key()
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)   # the app's logger reaches caplog
    with caplog.at_level(logging.WARNING):
        result = dmg.read_list(str(disk.data), get=get, release_url=du.RELEASE_URL, keys=keys, revoked=(),
                               shipped_floor=0)
    assert result.status == data_manifest.FAILED and raw in result.detail
    assert raw in caplog.text
    b = box_for(disk, result)
    assert b.status.text() == "The update list could not be read. Check your connection and try again."
    assert shown(b.btn_retry) and shown(b.btn_later)
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    text = box_for(disk, result).status.text()
    assert text == "לא ניתן היה לקרוא את רשימת העדכונים. בדקו את החיבור ונסו שוב."
    assert not re.search('[A-Za-z(]', text)


def test_a_list_read_but_not_saved_here_points_at_the_disk_not_the_connection(disk, monkeypatch, caplog):
    """The list was downloaded and verified, but this computer's floor could not be written (a full
    disk, a read-only folder): also FAILED, and "check your connection" cannot help, so the window
    says where to look. The file system's error goes to the log, as the network's does."""
    import logging
    import re

    from shared import data_signing, data_state
    from tests.data_release_fakes import FakeRelease, manifest_bytes, new_key
    key_id, key, keys = new_key()
    rel = FakeRelease()
    rel.put(data_signing.envelope_name(4), data_signing.make_envelope(manifest_bytes(4), [(key_id, key)]))

    def full_disk(*a, **kw):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(data_state, 'accept_sequence', full_disk)
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)
    with caplog.at_level(logging.WARNING):
        result = dmg.read_list(str(disk.data), get=rel.get, release_url=du.RELEASE_URL, keys=keys, revoked=(),
                               shipped_floor=0)
    assert result.status == data_manifest.FAILED
    assert result.detail.startswith(data_manifest.STATE_NOT_SAVED) and "No space left" in result.detail
    assert "No space left" in caplog.text
    b = box_for(disk, result)
    assert b.status.text() == ("The update list was read but could not be saved on this computer. Check that "
                               "the data folder can be written to and that the disk has free space, then try again.")
    assert shown(b.btn_retry) and shown(b.btn_later)
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    text = box_for(disk, result).status.text()
    assert text == ("רשימת העדכונים נקראה, אך לא ניתן היה לשמור אותה במחשב הזה. "
                    "יש לוודא שאפשר לכתוב לתיקיית הנתונים ושיש מקום פנוי בכונן, ולנסות שוב.")
    assert "החיבור" not in text and not re.search('[A-Za-z(]', text)


def test_no_internet_opens_a_page_in_the_window_and_its_choice_goes_to_the_pack_window(disk, monkeypatch):
    """"No internet on this computer?" is there while the list is read (an offline computer need
    not wait): a page in the same window with the steps and the folder or zip to choose; Back
    returns to the choice; a cancelled picker leaves the page as it was."""
    from desktop import offline_pack
    assert fr.INSTALL_FROM_FILE is offline_pack.install_from_file
    assert fr.PICK_FOLDER is offline_pack.pick_folder and fr.PICK_FILES is offline_pack.pick_files
    b = fr.FirstRunDialog(Window(), True, DATABASES, data_dir=str(disk.data))
    assert shown(b.btn_from_file) and b.offline_box.isHidden()
    b.btn_from_file.click()
    assert shown(b.offline_box) and b.choose_box.isHidden() and b.heading.text() == "No internet on this computer?"
    assert b.btn_download.isHidden() and b.btn_later.isHidden() and b.btn_from_file.isHidden()
    assert shown(b.btn_back) and shown(b.btn_pick_folder) and shown(b.btn_pick_zip)
    step1 = b.findChild(QWidget, 'step 1').text()
    assert 'https://github.com/gershuni/GenizahSearch/releases' in step1 and 'Do not unzip them' in step1
    b.btn_back.click()
    assert b.offline_box.isHidden() and shown(b.choose_box) and b.heading.text().startswith("Before you can search")
    opened, folders = [], [[], ['D:/research data']]
    monkeypatch.setattr(fr, 'PICK_FOLDER', lambda parent: folders.pop(0))
    monkeypatch.setattr(fr, 'PICK_FILES', lambda parent: ['D:/data.zip'])
    monkeypatch.setattr(fr, 'INSTALL_FROM_FILE', lambda win, pick: opened.append((win, pick(None))))
    b.open_offline()
    b.btn_pick_folder.click()                                  # the picker cancelled: the page stays
    assert b.choice is None and b.result() == 0 and shown(b.offline_box)
    b.btn_pick_folder.click()
    assert b.choice == fr.FROM_FILE and b.picked == ['D:/research data']
    assert fr.act(b.win, b) == fr.FROM_FILE
    assert opened == [(b.win, ['D:/research data'])]          # not picked twice
    zipped = fr.FirstRunDialog(Window(), True, DATABASES, data_dir=str(disk.data))
    zipped.open_offline()
    zipped.btn_pick_zip.click()
    assert zipped.choice == fr.FROM_FILE and zipped.picked == ['D:/data.zip']


def test_the_reason_is_hebrew_in_a_hebrew_window(disk, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    b = box_for(disk, dmg.ListResult(data_manifest.UNAVAILABLE, detail='x'))
    assert b.status.text() == "רשימת העדכונים אינה זמינה כרגע; נסו מאוחר יותר. הנתונים המותקנים לא השתנו."
    assert b.btn_later.text() == "מאוחר יותר" and b.btn_retry.text() == "נסה שוב"
    assert b.windowTitle() == "הגדרת נתוני המחקר"
    assert b.heading.text() == "כדי לחפש, התוכנה צריכה את נתוני המחקר שלה"
    assert b.subtitle.text() == "הנתונים יורדים פעם אחת ונבדקים לפני השימוש."


def test_build_shows_when_transcriptions_txt_is_here_and_runs_the_window_build(disk, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, dmg.ListResult(data_manifest.FAILED, detail='offline'))
    assert shown(b.btn_build)
    b.win._index_build_running = lambda: False                # "Start indexing?" answered No
    b.btn_build.click()
    assert b.win.built == [1] and b.choice is None            # the window stays
    b.win._index_build_running = lambda: True
    b.btn_build.click()
    assert b.choice == fr.BUILD
    assert fr.act(b.win, b) == fr.BUILD and b.win.built == [1, 1]     # started once each click, not again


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

    def cancel(self):
        self.cancel_asked = True

    def end(self, states=None):
        self.ended = True
        for item in self.items:
            item.state = (states or {}).get(item.name, du.REPLACED)
        self.finished.emit(self.items)


class FakeDownload(QObject):
    finished = pyqtSignal(bool, str)
    progressed = pyqtSignal(str, object, object)

    def __init__(self, offer):
        super().__init__()
        self.offer = offer
        self.ended = False
        self.cancelled = False
        self.stage, self.done, self.total = '', 0, 0

    def is_active(self):
        return not self.ended

    def report(self, stage, done, total):
        self.stage, self.done, self.total = stage, done, total
        self.progressed.emit(stage, done, total)

    def cancel(self):
        self.cancelled = True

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
    b.checks['visual_similarity.db'].setChecked(True)         # the non-recommended items ticked
    b.checks['readings.db'].setChecked(True)
    b.checks['word_positions.db'].setChecked(True)
    b.btn_download.click()
    assert b.choice == fr.DOWNLOAD
    assert fr.act(b.win, b) == fr.DOWNLOAD
    assert len(runs) == 1 and len(downloads) == 1 and listed == []    # the list is not read twice
    assert [u['name'] for u in runs[0].updates] == [s.name for s in dc.SPECS if s.kind == dc.SQLITE]
    assert all(u['current'] == 'not installed' for u in runs[0].updates)
    assert downloads[0].offer.name == 'main-index'
    assert b.win._data_update is runs[0] and b.win._first_run_box is b
    # The same window, now not modal, follows the download; no Data Manager is opened.
    assert b.stage == fr.DOWNLOADING and not b.isModal() and b.isVisible()
    assert getattr(b.win, '_data_manager', None) is None
    assert b.heading.text() == "Downloading the research data"
    assert shown(b.btn_cancel) and shown(b.btn_hide) and not shown(b.btn_download) and not shown(b.language_box)
    b.close()


def test_the_restart_question_comes_after_both_have_ended_and_a_missing_database_is_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    assert b.stage == fr.DOWNLOADING                          # the index is still downloading
    downloads[0].end(installed=True)
    assert b.stage == fr.FINISHED and b.isVisible()
    assert b.heading.text() == "The research data is installed"
    assert b.finished_text.text() == ("Searching works now. Catalog mode, the PGP tags list and the title "
                                      "translations start working after a restart.")
    assert shown(b.btn_restart) and shown(b.btn_restart_later) and not shown(b.btn_close)
    assert restarts == []
    b.btn_restart.click()
    assert restarts == [b]
    b.close()


def test_no_restart_question_when_only_the_index_was_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end({n: du.FAILED for n in DATABASES})
    downloads[0].end(installed=True)
    assert b.stage == fr.FINISHED and not b.needs_restart and shown(b.btn_close) and not shown(b.btn_restart)
    assert b.heading.text() == "Some of the research data could not be installed"
    assert "PGP documents: " in b.finished_text.text()       # by its plain name, with the reason
    b.close()


def test_no_restart_question_when_nothing_that_was_missing_was_installed(disk, fakes):
    runs, downloads, listed, restarts = fakes
    disk.put_index()
    b = box_for(disk, verified(), index_absent=False)
    for box in b.checks.values():
        box.setChecked(False)
    b.checks['pgp.db'].setChecked(True)          # one database, chosen on its own
    b.btn_download.click()
    disk.put(*DATABASES)                                      # there by the time the run starts
    fr.act(b.win, b)
    assert len(runs) == 1 and downloads == []
    runs[0].end()
    assert b.stage == fr.FINISHED and not b.needs_restart and shown(b.btn_close)
    assert b.finished_text.isHidden()                         # nothing that was missing went in
    b.close()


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


def test_the_databases_one_by_one_open_in_the_window_and_close_again(disk, fakes):
    """"choose one by one", on the databases' own line, shows their own tickboxes under it;
    "hide the list" folds them away, their ticks kept."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    assert shown(b.db_link) and b.db_link.text() == "choose one by one"
    assert b.db_children.isHidden()
    b.db_link.click()
    assert shown(b.db_children) and shown(b.checks['pgp.db'])
    assert b.db_link.text() == "hide the list"
    b.checks['pgp.db'].setChecked(False)
    b.db_link.click()
    assert b.db_children.isHidden() and not b.checks['pgp.db'].isChecked()
    assert 'pgp.db' not in b.selected() and getattr(b.win, '_data_manager', None) is None
    assert b.result() == 0 and runs == [] and downloads == []             # the window stays open


def test_the_databases_tickbox_is_partly_ticked_when_some_are_and_ticks_all_on_a_click(disk):
    b = box_for(disk, verified())
    group = b.db_group
    recommended = 100 + 10 * len(DATABASES)
    b.checks['pgp.db'].setChecked(False)
    assert group.checkState() == Qt.CheckState.PartiallyChecked
    assert b.btn_download.text() == f"Download ({recommended - 10:.1f} MB)"
    group.click()                                              # partly ticked: all of them in
    assert group.checkState() == Qt.CheckState.Checked and all(b.checks[n].isChecked() for n in DATABASES)
    group.click()                                              # all ticked: all of them out
    assert group.checkState() == Qt.CheckState.Unchecked and not any(b.checks[n].isChecked() for n in DATABASES)
    assert b.selected() == ['main-index']
    for n in DATABASES:
        b.checks[n].setChecked(True)
    assert group.checkState() == Qt.CheckState.Checked


def test_one_database_missing_has_no_group_and_no_one_by_one_link(disk):
    disk.put_index()
    disk.put(*[n for n in DATABASES if n != 'pgp.db'])
    b = box_for(disk, verified(), index_absent=False)
    assert b.checks['pgp.db'].text() == "PGP documents"
    assert b.db_group is None and b.db_link is None
    # No index missing: no Indexes group, so neither the transcriptions nor the note.
    assert dc.CORPUS_NAME not in b.checks and b.corpus_caption is None and b.build_note is None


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


def leave_index_out(b, corpus=True):
    """Untick the search index and tick (or not) the transcriptions it is then built from."""
    b.checks['main-index'].setChecked(False)
    b.checks[dc.CORPUS_NAME].setChecked(corpus)


def test_an_index_left_out_is_built_from_the_transcriptions_which_are_then_recommended(disk):
    """One option (2026-12-07): no way to choose; the transcriptions' line says whether they are
    needed, and is highlighted while an index left out is built from them."""
    b = box_for(disk, verified())
    assert b.findChild(QRadioButton) is None and not b.building()
    assert b.corpus_row.styleSheet() == ""
    b.checks['main-index'].setChecked(False)
    assert not b.building() and b.left_out() == ['main-index'] and b.builds() == []
    assert b.corpus_row.styleSheet() != ""                    # highlighted
    assert b.corpus_caption.text() == ("Recommended: the search index will be built from it on this computer. "
                                       "Without it, nothing is built now; you can set it up later.")
    b.checks[dc.CORPUS_NAME].setChecked(True)
    assert b.building() and b.builds() == ['main-index']
    assert b.corpus_caption.text() == "Recommended: the search index will be built from it on this computer."
    b.checks['main-index'].setChecked(True)                   # downloaded after all: the file is not needed
    assert not b.building() and b.corpus_row.styleSheet() == ""
    assert b.corpus_caption.text().startswith("Not needed: ")
    assert dc.CORPUS_NAME in b.selected()                      # still ticked, so still downloaded


@pytest.mark.parametrize('case', ['index here', 'no transcriptions offer', 'no index offer'])
def test_the_transcriptions_and_the_note_show_only_with_an_index_that_can_be_built(disk, case):
    offers = every_offer()
    if case == 'index here':
        disk.put_index()
    elif case == 'no transcriptions offer':
        del offers[dc.CORPUS_NAME]
    else:
        del offers['main-index']
    b = box_for(disk, verified(offers), index_absent=case != 'index here')
    assert dc.CORPUS_NAME not in b.checks and b.corpus_caption is None and b.build_note is None
    if case == 'no transcriptions offer':
        b.checks['main-index'].setChecked(False)              # left out, with nothing to build it from
        assert b.builds() == [] and not b.building()


def test_with_transcriptions_txt_here_an_index_left_out_is_built_from_it(disk, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, verified())
    assert dc.CORPUS_NAME not in b.checks and shown(b.build_note)  # nothing to download: it is here
    b.checks['main-index'].setChecked(False)
    assert b.builds() == ['main-index']
    assert b.btn_download.text() == f"Download ({10 * len(DATABASES):.1f} MB)"
    b.db_group.click()                                         # nothing left to download: the build alone
    assert b.btn_download.text() == "Build from Transcriptions.txt" and b.btn_download.isEnabled()
    b.win._index_build_running = lambda: True
    b.btn_download.click()
    assert b.win.built == [1] and b.choice == fr.BUILD


def test_leaving_the_index_out_changes_the_download_size_and_its_line(disk):
    """The transcriptions (30 MB, 90 on disk) in place of the index's download; the built index
    still takes its 300 MB on disk."""
    n = len(DATABASES)
    b = box_for(disk, verified())
    leave_index_out(b)
    assert b.btn_download.text() == f"Download ({10 * n + 30:.1f} MB)" and b.btn_download.isEnabled()
    assert b.findChild(QWidget, 'line').text() == (
        f"{10 * n + 30:.1f} MB to download, about {20 * n + 90 + 300:.1f} MB on disk once built. The build takes "
        "a while; you can keep using the app.")
    b.checks['main-index'].setChecked(True)
    assert b.btn_download.text() == f"Download ({10 * n + 100 + 30:.1f} MB)"   # both, as ticked


def test_the_disk_check_for_an_index_built_here_counts_it_and_the_transcriptions(disk):
    """The index volume: the download needs 100 + 300 + 512 MB, the build 300 + 512 MB (the built
    size and the margin). The data volume: the transcriptions' 90 + 50 MB beside the databases'."""
    free = {'index volume': 850 * MB}

    def volume(folder):
        key = 'data volume' if folder == str(disk.data) else 'index volume'
        return key, free.get(key, 10 ** 15)
    b = box_for(disk, verified(), volume=volume)
    assert b.disk_label.text() == "Not enough disk space: 912.0 MB needed, 850.0 MB free."
    leave_index_out(b)
    assert b.disk_label.isHidden() and b.btn_download.isEnabled()
    free['index volume'] = 800 * MB
    b.refresh()
    assert b.disk_label.text() == "Not enough disk space: 812.0 MB needed, 800.0 MB free."
    assert not b.btn_download.isEnabled()
    free.update({'index volume': 10 ** 15, 'data volume': len(DATABASES) * (20 + 50) * MB})
    b.refresh()
    assert not b.btn_download.isEnabled() and " needed, " in b.disk_label.text()     # + 90 + 50 MB
    b.checks[dc.CORPUS_NAME].setChecked(False)
    assert b.btn_download.isEnabled() and b.disk_label.isHidden()


def test_download_with_the_index_left_out_installs_the_databases_and_the_transcriptions_and_no_index(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    leave_index_out(b)
    b.btn_download.click()
    assert fr.act(b.win, b) == fr.DOWNLOAD
    assert len(runs) == 1 and downloads == [] and listed == []
    assert [u['name'] for u in runs[0].updates] == DATABASES + [dc.CORPUS_NAME]
    assert b.win.built == []                                  # not before the transcriptions are in
    b.close()


def test_the_build_starts_once_when_the_transcriptions_are_in_and_the_window_says_so(disk, fakes):
    """A restart during the build would wait for all of it (the close waits, with no Cancel): the
    last stage says the build runs, and that the parts read at start come with the next start."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    leave_index_out(b)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    assert b.win.built == [1] and restarts == []
    assert b.stage == fr.FINISHED and not b.needs_restart and shown(b.btn_close)
    assert b.heading.text() == "The search index is being built"
    assert "next time you start" in b.next_text.text()
    b.close()


def test_no_build_when_the_transcriptions_could_not_be_downloaded(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    leave_index_out(b)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end({dc.CORPUS_NAME: du.FAILED})
    assert b.win.built == []
    assert b.needs_restart and shown(b.btn_restart)          # the databases still ask
    assert b.finished_text.text().startswith("Transcriptions (MiDRASH): ")
    b.close()


def test_build_here_with_every_database_here_asks_no_restart(disk, fakes):
    """The transcriptions are read by the build, not at startup: their arrival asks no restart."""
    runs, downloads, listed, restarts = fakes
    disk.put(*DATABASES)
    b = box_for(disk, verified())
    leave_index_out(b)
    b.btn_download.click()
    fr.act(b.win, b)
    assert [u['name'] for u in runs[0].updates] == [dc.CORPUS_NAME] and downloads == []
    runs[0].end()
    assert b.win.built == [1] and not b.needs_restart and b.next_text.isHidden()
    b.close()


def test_the_choice_is_hebrew_with_its_sizes_isolated(disk, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    b = box_for(disk, verified())
    assert b.checks[dc.CORPUS_NAME].text() == "קובץ התעתיקים של MiDRASH"
    assert b.corpus_caption.text() == "לא הכרחי: אינדקס החיפוש יגיע בהורדה. שימושי לבנייה מחדש שלו בעתיד."
    assert b.build_note.text().startswith("חיבור איטי? אפשר להשאיר אינדקס לא מסומן")
    assert b.db_link.text() == "בחירה אחד אחד" and b.btn_from_file.text() == "אין אינטרנט במחשב הזה?"
    leave_index_out(b)
    n = len(DATABASES)
    assert b.corpus_caption.text() == "מומלץ: אינדקס החיפוש ייבנה ממנו במחשב הזה."
    assert b.findChild(QWidget, 'line').text() == (
        f"{LRI}{10 * n + 30:.1f} MB{PDI} להורדה, כ-{LRI}{20 * n + 90 + 300:.1f} MB{PDI} בכונן אחרי הבנייה. "
        "הבנייה לוקחת זמן, ואפשר להמשיך לעבוד בתוכנה בינתיים.")
    assert b.lang_buttons['he'].isChecked() and not b.lang_buttons['en'].isChecked()
    b.open_offline()
    assert b.btn_pick_folder.text() == "בחירת התיקייה..." and b.btn_pick_zip.text() == "בחירת קובץ zip..."
    assert b.findChild(QWidget, 'offline tip').text().startswith("מתקינים את התוכנה במחשב בלי אינטרנט? שימו")


# ── The download's progress, Hide, Cancel (the window's second stage) ─


def test_one_bar_for_everything_with_each_lines_state(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    n = len(DATABASES)
    total = (100 + 10 * n) * MB
    assert b.job.total == total and b.bar.value() == 0
    assert b.part_labels['main-index'].text() == "Waiting" and b.part_labels[fr.DATABASES].text() == "Waiting"
    downloads[0].report(idl.DOWNLOAD, 50 * MB, 100 * MB)
    assert b.part_labels['main-index'].text() == "Downloading: 50.0 MB of 100.0 MB"
    assert b.bar.value() == int(50 * MB * 1000 / total)
    item = runs[0].items[0]
    item.state, item.done, item.total = du.DOWNLOADING, 5 * MB, 10 * MB
    runs[0].item_changed.emit(item)
    assert b.part_labels[fr.DATABASES].text() == f"0 of {n} installed"
    assert b.amount.text().startswith(f"55.0 MB of {(100 + 10 * n):.1f} MB")
    assert b.percent.text() == f"{int(55 * MB * 100 / total)}%"
    downloads[0].report(idl.UNPACK, 1, 2)
    assert b.part_labels['main-index'].text() == "Unpacking"
    b.close()


def test_the_time_left_comes_once_the_rate_can_be_told(disk, fakes):
    runs, downloads, listed, restarts = fakes
    now = [0.0]
    job = fr.FirstRunInstall(Window(), verified(), ['main-index'], str(disk.data), clock=lambda: now[0])
    assert job.start() and job.time_left() is None
    now[0] = 2.0
    downloads[0].report(idl.DOWNLOAD, 10 * MB, 100 * MB)
    assert job.time_left() is None                            # not five seconds yet
    now[0] = 10.0
    downloads[0].report(idl.DOWNLOAD, 20 * MB, 100 * MB)
    assert job.time_left() == pytest.approx(40.0)             # 2 MB a second, 80 MB to go
    assert fr.time_left_text(40) == "less than a minute left"
    assert fr.time_left_text(70) == "about a minute left"
    assert fr.time_left_text(6 * 60) == "about 6 minutes left"
    assert fr.time_left_text(3 * 3600) == "about 3 hours left"
    assert fr.time_left_text(None) == ""


def test_hide_keeps_it_going_and_the_end_shows_the_window_again(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    b.btn_hide.click()
    assert not b.isVisible() and b.win._first_run_box is b
    runs[0].end()
    downloads[0].end(installed=True)
    assert b.isVisible() and b.stage == fr.FINISHED
    assert b.next_text.text() == ("Later updates are offered at startup, and Settings › Data › Manage data shows "
                                  "everything that is installed.")
    b.btn_restart_later.click()
    assert not b.isVisible() and restarts == []


def test_cancel_stops_both_and_says_what_stays(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    b.btn_cancel.click()
    assert getattr(runs[0], 'cancel_asked', False) and downloads[0].cancelled
    assert not b.btn_cancel.isEnabled() and b.amount.text() == "Cancelling..."
    runs[0].end({n: du.CANCELLED for n in DATABASES})
    downloads[0].end(installed=False)                         # a cancelled download has no reason
    assert b.stage == fr.FINISHED and b.heading.text() == "The download was cancelled"
    assert not b.needs_restart and b.part_labels['main-index'].text() == "Cancelled"
    b.close()


# ── The language in the corner ──────────────────────────────────────


def test_the_other_language_is_saved_and_the_app_restarts(disk, monkeypatch):
    saved, restarted = [], []
    monkeypatch.setattr(fr, 'save_language', saved.append)
    monkeypatch.setattr(fr, 'relaunch_looks_possible', lambda: True)
    monkeypatch.setattr(fr, 'request_restart', lambda: restarted.append(1))
    b = box_for(disk, verified())
    assert b.lang_buttons['en'].isChecked() and shown(b.language_box)
    b.lang_buttons['en'].click()                              # the language it is in: nothing
    assert b.choice is None and b.lang_buttons['en'].isChecked()
    b.lang_buttons['he'].click()
    assert b.choice == fr.LANGUAGE and b.language == 'he'
    assert fr.act(b.win, b) == fr.LANGUAGE
    assert saved == ['he'] and restarted == [1] and b.win.closed == [1]


def test_without_a_restart_the_language_comes_at_the_next_start(disk, monkeypatch):
    saved, told = [], []
    monkeypatch.setattr(fr, 'save_language', saved.append)
    monkeypatch.setattr(fr, 'relaunch_looks_possible', lambda: False)
    monkeypatch.setattr(fr.QMessageBox, 'information', lambda *a: told.append(a[2]))
    assert not fr.change_language(Window(), 'he')
    assert saved == ['he'] and told == ["The language changes the next time you start the app."]


# ── What's New on a new installation ────────────────────────────────


@pytest.mark.parametrize('kept, seen', [({}, 'this one'), ({'tips_starts': 3}, 'not named'),
                                        ({'whats_new_seen': '11.0.0'}, '11.0.0')])
def test_a_new_installation_has_no_news_and_a_missing_index_marks_none_as_seen(disk, monkeypatch, kept, seen):
    """The first-run window comes to a user who has run the program before too, when their index
    is missing: what is new to them stays new."""
    from desktop import whats_new
    wanted = {'this one': whats_new.APP_VERSION, 'not named': whats_new.OTHERWISE}.get(seen, seen)
    kept = dict(kept)
    monkeypatch.setattr(whats_new, '_read_app_config', lambda: (dict(kept), None))
    monkeypatch.setattr(whats_new, 'save_app_config', kept.update)
    fr.offer_setup(Window(), data_dir=str(disk.data), run_box=lambda box: None)
    assert kept[whats_new.STATE_KEY]['seen'] == wanted


def test_a_database_the_run_has_installed_counts_at_once(disk, fakes):
    """The run marks each item as it goes; its end comes after the last one (Codex, PR 254): the
    bar must not move back when a database goes in."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    first = runs[0].items[0]
    first.state, first.done, first.total = du.DOWNLOADING, 10 * MB, 10 * MB
    runs[0].item_changed.emit(first)
    before = b.bar.value()
    first.state = du.REPLACED
    runs[0].item_changed.emit(first)
    assert b.bar.value() == before and b.job.part_done(first.name) == 10 * MB
    assert b.part_labels[fr.DATABASES].text() == f"1 of {len(DATABASES)} installed"
    b.close()


def test_no_restart_offer_while_the_index_builds_even_when_a_database_failed(disk, fakes):
    """Restart now would wait for the whole build (Codex, PR 254): with "build here", the failures
    are listed and the build is named, with no restart offer."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    leave_index_out(b)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end({'pgp.db': du.FAILED})
    assert b.win.built == [1]
    assert b.heading.text() == "Some of the research data could not be installed"
    assert not b.needs_restart and shown(b.btn_close) and not shown(b.btn_restart)
    assert b.next_text.text().startswith("The search index is being built on this computer")
    b.close()


def test_a_declined_build_is_not_reported_as_running(disk, fakes):
    """The build asks first ("Start indexing?"); No starts nothing (Codex, PR 254): the window says
    the index is not built yet and where to build it, and the databases still offer the restart."""
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.win._index_build_running = lambda: False            # run_indexing asked, and was told No
    leave_index_out(b)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    assert b.win.built == [1]
    assert b.heading.text() == "The research data is installed"
    assert b.next_text.text().startswith("The search index is not built yet")
    assert b.needs_restart and shown(b.btn_restart)
    b.close()


# ── The way back: the no-index bar's button ─────────────────────────


def test_the_no_index_bar_offers_to_set_up_the_data_again(disk, monkeypatch):
    win = Window()
    idl.mark_no_index(win)
    bar = win.index_rebuild_bar
    assert bar.lbl_msg.text() == "There is no search index on this computer yet, so searching is off."
    assert not bar.btn_action.isHidden() and bar.btn_action.text() == "Set up the research data..."
    assert bar.bar.isHidden()
    reopened = []
    monkeypatch.setattr(fr, 'reopen_setup', lambda w: reopened.append(w))
    bar.btn_action.click()
    assert reopened == [win]
    bar.set_message("Downloading the search index: 5%")       # any progress takes the button away
    assert bar.btn_action.isHidden() and not bar.bar.isHidden()


def test_reopen_shows_the_window_for_what_is_still_missing(disk):
    shown_boxes = []
    assert fr.reopen_setup(Window(), data_dir=str(disk.data), run_box=shown_boxes.append) == fr.LATER
    assert len(shown_boxes) == 1 and shown_boxes[0].index_absent
    disk.put_all_recommended()
    assert fr.reopen_setup(Window(), data_dir=str(disk.data), run_box=shown_boxes.append) is None
    assert len(shown_boxes) == 1                              # nothing missing: nothing shown


def test_reopen_brings_back_a_hidden_download(disk, fakes):
    runs, downloads, listed, restarts = fakes
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    b.btn_hide.click()
    boxes = []
    assert fr.reopen_setup(b.win, data_dir=str(disk.data), run_box=boxes.append) is None
    assert boxes == [] and b.isVisible() and b.stage == fr.DOWNLOADING
    b.close()


def test_the_restart_question_has_yes_as_its_default(monkeypatch):
    """On Windows the question settled on No (2026-12-07): Yes is set as the default."""
    asked = []

    def question(parent, title, text, buttons=None, default=None):
        asked.append((buttons, default))
        return QMessageBox.StandardButton.No
    monkeypatch.setattr(fr.QMessageBox, 'question', question)
    assert fr.offer_restart(Window()) is False
    yes, no = QMessageBox.StandardButton.Yes, QMessageBox.StandardButton.No
    assert asked == [(yes | no, yes)]



# ── The letter-level index (B2, the approved one-option boards) ─────


class LetterWindow(Window):
    """A window that also builds the letter-level index (``run_passage_index_build``)."""

    def __init__(self):
        super().__init__()
        self.letter_builds = []
        self.building = False

    def run_passage_index_build(self, confirm=True):
        self.letter_builds.append(confirm)

    def _index_build_running(self):
        return self.building


def letter_box(disk, offers=None, win=None):
    _index_absent, absent = fr.missing_now(str(disk.data))
    b = fr.FirstRunDialog(win or LetterWindow(), True, absent, data_dir=str(disk.data), index_dir=str(disk.index),
                          volume=plenty)
    b._on_listed(verified(offers or every_offer(letter=True)))
    return b


def test_the_letter_level_index_is_offered_ticked_under_the_search_index(disk):
    b = letter_box(disk)
    assert b.index_names() == ['main-index', dc.LETTER_LEVEL_NAME]
    assert [it.name for it in b.items][:2] == ['main-index', dc.LETTER_LEVEL_NAME]
    box = b.checks[dc.LETTER_LEVEL_NAME]
    assert box.isChecked() and box.text() == "Letter-level search index"
    assert b.findChild(QLabel, 'letter caption').text() == "Fast parallels in Parallels Search"
    assert b.findChild(QWidget, f'size:{dc.LETTER_LEVEL_NAME}').text() == "60.0 MB"
    assert b.corpus_caption.text() == ("Not needed: both indexes will be downloaded. Useful if you ever want to "
                                       "rebuild them.")
    assert not shown(b.not_offered_label)
    assert b.findChild(QWidget, 'line').text() == (
        f"{160 + 10 * len(DATABASES):.1f} MB to download, about {420 + 20 * len(DATABASES):.1f} MB on disk")


@pytest.mark.parametrize('left, words', [
    ([dc.LETTER_LEVEL_NAME], "Recommended: the letter-level index will be built from it on this computer "
                             "(about 10 minutes)."),
    (['main-index', dc.LETTER_LEVEL_NAME], "Recommended: both indexes will be built from it on this computer."),
], ids=['letter-level', 'both'])
def test_an_index_left_out_is_built_here_and_the_transcriptions_say_which(disk, left, words):
    b = letter_box(disk)
    for name in left:
        b.checks[name].setChecked(False)
    assert b.corpus_row.styleSheet() != ""                    # highlighted
    assert b.corpus_caption.text() == words + " Without it, nothing is built now; you can set it up later."
    b.checks[dc.CORPUS_NAME].setChecked(True)
    assert b.corpus_caption.text() == words and b.builds() == left
    assert b.building_letter() and b.building() == ('main-index' in left)
    assert dc.LETTER_LEVEL_NAME not in b.selected()
    # Its size on disk is counted, with nothing to download for it; the line says it is built.
    assert any(it.name == dc.LETTER_LEVEL_NAME and it.download == 0 and it.disk == 120 * MB
               for it in b.selected_items())
    assert "once built" in b.findChild(QWidget, 'line').text()


def test_without_a_window_that_builds_it_the_letter_level_index_is_only_downloaded(disk):
    b = letter_box(disk, win=Window())                         # no run_passage_index_build
    assert b.buildable() == ['main-index']
    b.checks[dc.LETTER_LEVEL_NAME].setChecked(False)
    assert b.left_out() == [] and b.corpus_caption.text().startswith("Not needed: ")


def test_a_letter_level_entry_of_another_layout_is_not_offered(disk):
    offers = every_offer(letter=True)
    offers[dc.LETTER_LEVEL_NAME].extra['layout'] = {'layout_version': 99}
    b = letter_box(disk, offers)
    assert dc.LETTER_LEVEL_NAME not in b.checks
    assert b.not_offered_label.text() == "The update list does not offer these now: Letter-level index."


def test_the_letter_level_index_alone_missing_opens_no_window(disk):
    """It has its own question at startup (genizah_app.py): the first-run window opens for the search
    index or the databases, and lists the letter-level index when it does."""
    disk.put_all_recommended()
    assert fr.missing_now(str(disk.data), str(disk.index)) == (False, [])
    shown_boxes = []
    assert fr.offer_setup(Window(), data_dir=str(disk.data), index_dir=str(disk.index),
                          run_box=shown_boxes.append) is None and shown_boxes == []


@pytest.fixture
def letter_fakes(fakes, monkeypatch):
    letters = []

    def start_passage_download(win, offer, **kw):
        dl = FakeDownload(offer)
        letters.append(dl)
        return dl
    monkeypatch.setattr(fr.passage_download, 'start_passage_download', start_passage_download)
    return fakes + (letters,)


def test_download_starts_the_letter_level_download_beside_the_index_and_says_it_works(disk, letter_fakes):
    runs, downloads, _listed, _restarts, letters = letter_fakes
    b = letter_box(disk)
    b.btn_download.click()
    fr.act(b.win, b)
    assert [d.offer.name for d in downloads] == ['main-index']
    assert [d.offer.name for d in letters] == [dc.LETTER_LEVEL_NAME]
    job = b.job
    assert [key for key, _w, _s in job.parts()][:2] == ['main-index', dc.LETTER_LEVEL_NAME]
    letters[0].report('download', 30 * MB, 60 * MB)
    assert dict((k, s) for k, _w, s in job.parts())[dc.LETTER_LEVEL_NAME] == "Downloading: 30.0 MB of 60.0 MB"
    letters[0].report('install', 0, 0)
    assert dict((k, s) for k, _w, s in job.parts())[dc.LETTER_LEVEL_NAME] == "Putting it in place"
    assert job.part_done(dc.LETTER_LEVEL_NAME) == 60 * MB
    runs[0].end()
    downloads[0].end()
    assert b.stage == fr.DOWNLOADING                          # the letter-level index still to come
    letters[0].end()
    assert b.stage == fr.FINISHED and dc.LETTER_LEVEL_NAME in job.installed
    assert "Letter-level search works now." in b.finished_text.text()
    b.close()


def test_left_out_the_letter_level_index_is_built_after_the_search_index_build(disk, letter_fakes):
    runs, downloads, _listed, _restarts, letters = letter_fakes
    b = letter_box(disk)
    for name in ('main-index', dc.LETTER_LEVEL_NAME):
        b.checks[name].setChecked(False)
    b.checks[dc.CORPUS_NAME].setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    assert downloads == [] and letters == []                  # both built here
    b.win.building = True                                      # run_indexing started the search index's build
    runs[0].end()
    assert b.win.built == [1] and b.win.letter_builds == []   # not two builds at once
    assert callable(b.win._after_index_build)
    b.win._after_index_build()                                 # the search index's build has ended
    assert b.win.letter_builds == [False]                      # the window stated the figures
    assert "after the search index" in b.finished_text.text() and not b.needs_restart
    b.close()


def test_with_the_search_index_downloaded_the_letter_level_build_starts_at_once(disk, letter_fakes):
    runs, downloads, _listed, _restarts, letters = letter_fakes
    b = letter_box(disk)
    b.checks[dc.LETTER_LEVEL_NAME].setChecked(False)
    b.checks[dc.CORPUS_NAME].setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    downloads[0].end()
    assert b.win.letter_builds == [False] and not hasattr(b.win, '_after_index_build')
    assert "being built on this computer (about 10 minutes)" in b.finished_text.text()
    b.close()



def test_the_disk_check_counts_what_the_letter_level_build_needs_while_it_runs(disk):
    """Codex on #264: its finished size (120 MB here) passed where its build (about 7.2 GB from the
    full corpus) would be refused after the download."""
    from desktop.passage_lifecycle import estimate_build_bytes_for
    b = letter_box(disk)
    b.checks[dc.LETTER_LEVEL_NAME].setChecked(False)
    b.checks[dc.CORPUS_NAME].setChecked(True)
    need = estimate_build_bytes_for(90 * MB)                 # the transcriptions' size on disk
    built = next(it for it in b.space_items() if it.name == dc.LETTER_LEVEL_NAME)
    assert built.disk == need > 120 * MB
    listed = next(it for it in b.selected_items() if it.name == dc.LETTER_LEVEL_NAME)
    assert listed.disk == 120 * MB                           # the line still says the finished size
    others = sum(it.download + it.disk for it in b.space_items() if it.name != dc.LETTER_LEVEL_NAME)
    margin = 2 * 1024 * MB

    def volume(folder, free=others + need - 1):
        return 'one volume', free
    b._volume = volume
    b.refresh()
    assert b.disk_problem().startswith("Not enough disk space") and not b.btn_download.isEnabled()
    b._volume = lambda folder: ('one volume', others + need + margin)
    b.refresh()
    assert b.disk_problem() == ''


def test_a_letter_level_build_refused_at_once_is_not_called_building(disk, letter_fakes):
    runs, downloads, _listed, _restarts, _letters = letter_fakes
    win = LetterWindow()

    def refused(confirm=True):
        win.letter_builds.append(confirm)
        win._passage_build_in_flight = False              # its own preflight said no (and why)
    win.run_passage_index_build = refused
    b = letter_box(disk, win=win)
    b.checks[dc.LETTER_LEVEL_NAME].setChecked(False)
    b.checks[dc.CORPUS_NAME].setChecked(True)
    b.btn_download.click()
    fr.act(b.win, b)
    runs[0].end()
    downloads[0].end()
    assert win.letter_builds == [False]
    assert "letter-level index is being built" not in b.finished_text.text()
    b.close()


# ── Where the data is kept (data location, plan section 3.9 item 1, boards 1-2) ──
# Under the choice, "Kept in:" with the data's folder (read-only, left to right), the free space
# of its drive, and Change... while the data can be moved (desktop/data_move_ask.py). When the
# drive has too little room, the red line names the drive and offers "Keep it on another
# drive...". Either runs the move's questions; the restart closes this window and the program.
# A download or an install from files started from a window that showed the row records the
# choice (data_location_confirmed).

from desktop import data_location_pick as pick  # noqa: E402
from desktop import data_move_ask  # noqa: E402
from shared import data_location as dl  # noqa: E402

GB = 1024 ** 3


class Drives(pick.Other):
    def __init__(self, free):
        self.free = free

    def free_bytes(self, path):
        return self.free


@pytest.fixture
def kept(tmp_path, monkeypatch):
    """The data kept in tmp/GenizahSearchPro, on a drive with 412 GB free; the move can be asked
    for, and asking is recorded."""
    root = str(tmp_path / 'GenizahSearchPro')
    seen = {'asked': [], 'restarts': []}
    monkeypatch.setattr(dl, 'root', lambda: root)
    monkeypatch.setattr(pick, 'system', lambda: Drives(412 * GB))
    monkeypatch.setattr(data_move_ask, 'can_ask', lambda: True)
    monkeypatch.setattr(data_move_ask, 'ask', lambda parent, **kw: seen['asked'].append((parent, kw)) or 'cancelled')
    monkeypatch.setattr(data_move_ask, 'restart_program',
                        lambda dialog, window: seen['restarts'].append((dialog, window)) or True)
    seen['root'] = root
    return seen


def test_the_window_says_where_the_data_is_kept_and_the_drive_s_free_space(disk, kept):
    b = box_for(disk, verified())
    assert shown(b.kept_row) and b.kept_label.text() == "Kept in:"
    assert b.kept_folder.text() == kept['root'] and b.kept_folder.isReadOnly()
    assert b.kept_free.text().endswith(" has 412.0 GB free.")
    assert shown(b.btn_change) and b.btn_change.text() == "Change..."


def test_the_folder_reads_left_to_right_in_a_hebrew_window(disk, kept, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft)       # as the app sets it in Hebrew
    try:
        b = box_for(disk, verified())
        assert b.layoutDirection() == Qt.LayoutDirection.RightToLeft
        assert b.kept_folder.layoutDirection() == Qt.LayoutDirection.LeftToRight
        assert b.kept_label.text() == "נשמרים בתיקייה:" and "412.0 GB" in b.kept_free.text()
    finally:
        APP.setLayoutDirection(Qt.LayoutDirection.LeftToRight)


def test_without_a_move_to_ask_for_the_row_has_no_change(disk, kept, monkeypatch):
    monkeypatch.setattr(data_move_ask, 'can_ask', lambda: False)
    b = box_for(disk, verified())
    assert shown(b.kept_row) and b.btn_change.isHidden()


def test_change_asks_for_the_move_and_the_restart_closes_this_window_first(disk, kept, fakes):
    runs, downloads, _listed, _restarts = fakes
    b = box_for(disk, verified())
    b.btn_change.click()
    assert len(kept['asked']) == 1 and kept['asked'][0][0] is b
    assert b.choice is None, "nothing chosen until the move is asked for"
    assert kept['asked'][0][1]['restart']() is True
    assert kept['restarts'] == [(b, b.win)] and b.choice == fr.MOVE
    assert fr.act(b.win, b) == fr.MOVE and runs == [] and downloads == []


def test_before_anything_is_downloaded_change_only_chooses_the_folder(disk, kept):
    """Nothing of the update list in the data folder (a copy beside the program stays there):
    no question about moving the settings, and no word of it after the restart."""
    disk.put(DATABASES[0])                                      # beside the program
    b = box_for(disk, verified())
    b.btn_change.click()
    assert kept['asked'][0][1]['quiet'] is True


@pytest.mark.parametrize('what', ['database', 'index'])
def test_with_research_data_in_the_data_folder_change_asks_about_the_move(disk, kept, what):
    if what == 'index':
        disk.put_index()
    else:
        disk.put(DATABASES[0], where=disk.data)
    b = box_for(disk, verified())
    b.change_location()
    assert kept['asked'][0][1]['quiet'] is False
    assert fr.LOCATION_CONFIRMED_KEY not in genizah_core.load_app_config()


def test_too_little_room_names_the_drive_and_offers_another(disk, kept, monkeypatch):
    monkeypatch.setattr(fr, 'drive_letter', lambda folder: 'C:')
    b = box_for(disk, verified(), volume=lambda folder: ('one volume', 10 * MB))
    assert b.disk_label.text().startswith("Not enough disk space on drive C: ")
    assert b.disk_label.text().endswith(" needed, 10.0 MB free.")
    assert shown(b.btn_elsewhere) and b.btn_elsewhere.text() == "Keep it on another drive..."
    b.btn_elsewhere.click()
    assert len(kept['asked']) == 1 and kept['asked'][0][0] is b


def test_with_room_or_no_move_to_ask_for_there_is_no_other_drive_link(disk, kept, monkeypatch):
    assert box_for(disk, verified()).btn_elsewhere.isHidden()
    monkeypatch.setattr(data_move_ask, 'can_ask', lambda: False)
    b = box_for(disk, verified(), volume=lambda folder: ('one volume', 10 * MB))
    assert shown(b.disk_label) and b.btn_elsewhere.isHidden()


def test_without_a_drive_letter_the_red_line_is_as_it_was(disk, kept):
    b = box_for(disk, verified(), volume=lambda folder: ('one volume', 10 * MB))
    assert b.disk_label.text().startswith("Not enough disk space: ")


def test_a_download_from_the_window_records_where_the_data_is_kept(disk, kept, fakes):
    b = box_for(disk, verified())
    b.btn_download.click()
    fr.act(b.win, b)
    assert genizah_core.load_app_config().get(fr.LOCATION_CONFIRMED_KEY) is True
    b.close()


def test_later_records_nothing(disk, kept, fakes):
    b = box_for(disk, verified())
    b.btn_later.click()
    fr.act(b.win, b)
    assert fr.LOCATION_CONFIRMED_KEY not in genizah_core.load_app_config()


def test_an_install_from_files_records_where_the_data_is_kept(disk, kept, monkeypatch):
    monkeypatch.setattr(fr, 'INSTALL_FROM_FILE', lambda win, pick: None)
    monkeypatch.setattr(fr, 'PICK_FOLDER', lambda parent: ['D:/research data'])
    b = fr.FirstRunDialog(Window(), True, DATABASES, data_dir=str(disk.data))
    b.open_offline()
    b.btn_pick_folder.click()
    assert fr.act(b.win, b) == fr.FROM_FILE
    assert genizah_core.load_app_config().get(fr.LOCATION_CONFIRMED_KEY) is True


def test_a_build_from_the_window_records_where_the_data_is_kept(disk, kept, tmp_path, monkeypatch):
    beside = tmp_path / 'Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    b = box_for(disk, dmg.ListResult(data_manifest.FAILED, detail='offline'))
    b.win._index_build_running = lambda: True
    b.btn_build.click()
    assert fr.act(b.win, b) == fr.BUILD
    assert genizah_core.load_app_config().get(fr.LOCATION_CONFIRMED_KEY) is True


# ── Pack files beside the program: where the data goes, asked first (d3b, plan section 3.9 item 1) ──
# Setup copied the offline data pack beside the program. Until the place was chosen once
# (data_location_confirmed), and while the data can be moved, a small window with the same
# "Kept in:" row comes first: Install here, Change... or Later.

import os  # noqa: E402

from desktop import offline_pack  # noqa: E402

PACK = os.path.join('app', 'data-packs', 'GenizahSearch-data-7-databases.zip')


@pytest.fixture
def beside(monkeypatch):
    """One pack file beside the program; installing it is recorded and installs nothing."""
    seen = {'installed': []}
    monkeypatch.setattr(fr, 'beside_packs', lambda folder=None: [PACK])

    def install_beside(win, packs, **kw):
        seen['installed'].append(list(packs))
        return offline_pack.Beside(ok=True)
    monkeypatch.setattr(fr.offline_pack, 'install_beside', install_beside)
    return seen


def place_runner(click):
    """Show the place window: record it, then click the button named ``click``."""
    places = []

    def run(p):
        places.append(p)
        getattr(p, click).click()
    return places, run


def test_pack_files_ask_where_the_data_goes_then_install_there(disk, kept, beside):
    boxes, run = recorder()
    places, run_place = place_runner('btn_install')
    fr.offer_setup(Window(), run_box=run, run_place=run_place)
    p = places[0]
    assert p.windowTitle() == "Set up the research data"
    assert p.kept_folder.text() == kept['root'] and p.kept_free.text().endswith(" has 412.0 GB free.")
    assert shown(p.btn_change) and p.btn_install.text() == "Install here" and p.btn_install.isDefault()
    assert beside['installed'] == [[PACK]]
    assert genizah_core.load_app_config().get(fr.LOCATION_CONFIRMED_KEY) is True
    assert len(boxes) == 1        # still missing (nothing went in here): the first-run window follows


def test_later_installs_nothing_and_shows_nothing_more(disk, kept, beside):
    boxes, run = recorder()
    places, run_place = place_runner('btn_later')
    assert fr.offer_setup(Window(), run_box=run, run_place=run_place) == fr.LATER
    assert len(places) == 1 and beside['installed'] == [] and boxes == []
    assert fr.LOCATION_CONFIRMED_KEY not in genizah_core.load_app_config()


def test_closing_the_place_window_is_later(disk, kept, beside):
    boxes, run = recorder()
    assert fr.offer_setup(Window(), run_box=run, run_place=lambda p: p.reject()) == fr.LATER
    assert beside['installed'] == [] and boxes == []


def test_change_moves_the_data_first_and_installs_nothing_now(disk, kept, beside):
    boxes, run = recorder()
    win = Window()

    def run_place(p):
        p.btn_change.click()
        assert len(kept['asked']) == 1 and kept['asked'][0][0] is p
        assert kept['asked'][0][1]['restart']() is True
        assert kept['restarts'] == [(p, win)]
    assert fr.offer_setup(win, run_box=run, run_place=run_place) == fr.MOVE
    assert beside['installed'] == [] and boxes == []
    assert fr.LOCATION_CONFIRMED_KEY not in genizah_core.load_app_config()


def test_once_the_place_was_chosen_the_pack_files_install_without_a_question(disk, kept, beside):
    genizah_core.save_app_config({fr.LOCATION_CONFIRMED_KEY: True})
    places, run_place = place_runner('btn_later')
    fr.offer_setup(Window(), run_box=recorder()[1], run_place=run_place)
    assert places == [] and beside['installed'] == [[PACK]]


def test_when_the_data_cannot_be_moved_the_pack_files_install_as_before(disk, kept, beside, monkeypatch):
    monkeypatch.setattr(data_move_ask, 'can_ask', lambda: False)
    places, run_place = place_runner('btn_later')
    fr.offer_setup(Window(), run_box=recorder()[1], run_place=run_place)
    assert places == [] and beside['installed'] == [[PACK]]


def test_the_place_window_is_hebrew_in_hebrew(disk, kept, beside, monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    places, run_place = place_runner('btn_later')
    fr.offer_setup(Window(), run_box=recorder()[1], run_place=run_place)
    p = places[0]
    assert p.text.text() == "נתוני המחקר שתוכנית ההתקנה העתיקה ליד התוכנה מוכנים להתקנה."
    assert p.btn_install.text() == "התקנה כאן" and p.kept_label.text() == "נשמרים בתיקייה:"
