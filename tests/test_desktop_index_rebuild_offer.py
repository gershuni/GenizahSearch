"""The desktop's offer to rebuild an index of an earlier format.

Once per index, after startup: "Rebuild now" opens the existing rebuild (its own confirmation
follows); "Later" is remembered for that index, so a rebuilt or replaced index is a new
question; a current index is never asked about; nothing starts a rebuild by itself.
"""

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from unittest.mock import patch  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QWidget  # noqa: E402

from genizah_app import GenizahGUI  # noqa: E402
from shared.config import Config  # noqa: E402

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

_APP = QApplication.instance() or QApplication([])


class _Engine:
    index = object()

    def __init__(self, current):
        self.current = current

    def index_format_status(self):
        return {'current': self.current}


@pytest.fixture
def home(tmp_path):
    """An index folder with a committed main index, and the app config beside it."""
    db = tmp_path / "tantivy_db"
    db.mkdir()
    (db / "meta.json").write_text("{}", encoding="utf-8")
    with patch.object(Config, "INDEX_DIR", str(tmp_path)), \
            patch.object(Config, "CONFIG_FILE", str(tmp_path / "config.pkl")):
        yield db


def _window(current=False, answer='later'):
    w = GenizahGUI.__new__(GenizahGUI)
    QWidget.__init__(w)
    w.searcher = _Engine(current)
    w.indexer = object()
    w.asked, w.rebuilds = [], []
    w._ask_rebuild = lambda: w.asked.append(1) or answer
    w.run_indexing = lambda: w.rebuilds.append(1)
    return w


def test_an_old_index_is_offered_a_rebuild_and_later_is_remembered_for_it(home):
    w = _window(answer='later')
    w._offer_index_rebuild()
    assert w.asked == [1] and w.rebuilds == []
    w._offer_index_rebuild()                     # the next launch: the same index, not asked
    assert w.asked == [1]


def test_a_rebuilt_index_is_a_new_question(home):
    w = _window(answer='later')
    w._offer_index_rebuild()
    stamp = os.path.getmtime(home / "meta.json")
    os.utime(home / "meta.json", (stamp + 10, stamp + 10))      # committed again
    w._offer_index_rebuild()
    assert w.asked == [1, 1]


def test_rebuild_now_opens_the_existing_rebuild_and_its_confirmation(home):
    w = _window(answer='rebuild')
    w._offer_index_rebuild()
    assert w.rebuilds == [1]                     # run_indexing: "Start indexing?" follows


@pytest.mark.parametrize('current, indexer', [(True, True), (False, False)])
def test_no_offer_for_a_current_index_or_when_no_build_can_run(home, current, indexer):
    w = _window(current=current)
    if not indexer:
        w.indexer = None
    w._offer_index_rebuild()
    assert w.asked == [] and w.rebuilds == []


def test_the_offer_waits_while_another_window_waits_on_the_user(home):
    w = _window()
    with patch.object(QApplication, "activeModalWidget", return_value=QWidget()), \
            patch("genizah_app.QTimer.singleShot") as later:
        w._offer_index_rebuild()
    assert w.asked == [] and later.call_count == 1


@pytest.mark.parametrize('problem', ['unreadable', 'busy'])
def test_a_config_that_cannot_be_read_means_no_offer(home, problem):
    # The config reader answers {} for a config.pkl it cannot
    # read, never an exception, so that {} read as "no Later" and the offer was shown.
    (home.parent / "config.pkl").write_bytes(b"not a pickle")
    w = _window()
    if problem == 'busy':                        # held by antivirus or the indexer
        with patch("genizah_core.read_bytes", side_effect=PermissionError("in use")):
            w._offer_index_rebuild()
    else:
        w._offer_index_rebuild()
    assert w.asked == []


# --- the third answer, "Rebuild when I exit", and the close path that runs it ---------------
# (the offer names three outcomes; the build runs beside the live index.)

from pathlib import Path  # noqa: E402

from PyQt6.QtWidgets import QMessageBox, QPushButton  # noqa: E402

import genizah_app  # noqa: E402
import genizah_core  # noqa: E402
from shared.index_swap import BuildPlan  # noqa: E402

_ROOM = BuildPlan('beside', 15 * 1024 ** 3, 40 * 1024 ** 3, 13 * 1024 ** 3)
_NO_ROOM = BuildPlan('inplace', 15 * 1024 ** 3, 4 * 1024 ** 3, 13 * 1024 ** 3)


@pytest.fixture
def english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


def _config():
    return genizah_core.load_app_config()


def test_rebuild_when_i_exit_is_recorded_for_this_index_and_not_asked_again(home):
    w = _window(answer='on_exit')
    w._offer_index_rebuild()
    assert w.asked == [1] and w.rebuilds == []
    cfg = _config()
    assert cfg[GenizahGUI._REBUILD_ON_EXIT_KEY] == w._index_identity()
    assert GenizahGUI._REBUILD_LATER_KEY not in cfg
    w._offer_index_rebuild()                     # the next launch before any exit: not asked
    assert w.asked == [1]


def test_the_offer_names_three_outcomes_when_the_disk_has_room(home, english):
    w = _window()
    with patch.object(genizah_app, 'plan_build', return_value=_ROOM):
        box, buttons = GenizahGUI._rebuild_offer_box(w)
    assert {b.text() for b in box.buttons()} == {"Rebuild now", "Rebuild when I exit", "Later"}
    assert set(buttons) == {'rebuild', 'on_exit', 'later'}
    # Laid out Rebuild now | Rebuild when I exit | Later: accept, action, reject.
    assert [box.buttonRole(buttons[k]) for k in ('rebuild', 'on_exit', 'later')] == [
        QMessageBox.ButtonRole.AcceptRole, QMessageBox.ButtonRole.ActionRole, QMessageBox.ButtonRole.RejectRole]
    text = box.informativeText()
    for outcome in ("Rebuild now builds the new index beside the current one",
                    "Rebuild when I exit runs the build after you close the program",
                    "Later leaves the index as it is"):
        assert outcome in text
    assert "searching keeps working meanwhile" in text
    assert box.defaultButton() is buttons['later']


def test_without_room_the_offer_has_no_exit_answer_and_says_why(home, english):
    w = _window()
    with patch.object(genizah_app, 'plan_build', return_value=_NO_ROOM):
        box, buttons = GenizahGUI._rebuild_offer_box(w)
    assert {b.text() for b in box.buttons()} == {"Rebuild now", "Later"}
    assert 'on_exit' not in buttons
    text = box.informativeText()
    assert "not enough free disk space" in text and "about 15.0 GB needed, 4.0 GB free" in text
    assert "rebuilds it in place: searching waits until the build ends" in text


@pytest.mark.parametrize('clicked, answer', [('rebuild', 'rebuild'), ('on_exit', 'on_exit'),
                                             ('later', 'later'), (None, 'later')])
def test_each_button_is_its_answer_and_closing_the_window_is_later(home, clicked, answer):
    w = _window()
    real_make = GenizahGUI._rebuild_offer_box

    def make(self):
        box, buttons = real_make(self)
        box._chosen = buttons[clicked] if clicked else None
        return box, buttons

    with patch.object(genizah_app, 'plan_build', return_value=_ROOM), \
            patch.object(QMessageBox, 'exec', lambda box: None), \
            patch.object(QMessageBox, 'clickedButton', lambda box: box._chosen), \
            patch.object(GenizahGUI, '_rebuild_offer_box', make):
        assert GenizahGUI._ask_rebuild(w) == answer


class _Event:
    def __init__(self):
        self.ignored = False

    def ignore(self):
        self.ignored = True


def test_the_answer_names_the_index_not_its_folder(home):
    """A move of the data keeps the files' times; the answer, kept in the index folder's own
    config.pkl, must not ask again at the new place."""
    assert _window()._index_identity() == f"tantivy_db|{int(os.path.getmtime(home / 'meta.json'))}"


@pytest.mark.parametrize("key", [GenizahGUI._REBUILD_LATER_KEY, GenizahGUI._REBUILD_ON_EXIT_KEY])
@pytest.mark.parametrize("folder", ["here", "elsewhere"])
def test_an_answer_recorded_with_the_folder_is_still_read(home, key, folder):
    """Earlier versions named the folder too: the answer still counts, wherever it was given."""
    stamp = int(os.path.getmtime(home / "meta.json"))
    path = os.path.normcase(os.path.abspath(home)) if folder == "here" else os.path.join("D:", "Old", "Index", "tantivy_db")
    genizah_core.save_app_config({key: f"{path}|{stamp}"})
    w = _window()
    w._offer_index_rebuild()
    assert w.asked == []


def test_an_answer_for_another_index_or_folder_is_not_this_one(home):
    stamp = int(os.path.getmtime(home / "meta.json"))
    for answer in (f"tantivy_db|{stamp + 1}", f"{home}|{stamp + 1}", f"{home.parent / 'other_db'}|{stamp}",
                   "tantivy_db", f"|{stamp}", None, 7):
        genizah_core.save_app_config({GenizahGUI._REBUILD_LATER_KEY: answer})
        w = _window()
        w._offer_index_rebuild()
        assert w.asked == [1], answer
        genizah_core.save_app_config({GenizahGUI._REBUILD_LATER_KEY: None})


def _record_start(w):
    def start(mode, at_exit=False):
        w.started.append((mode, at_exit))
        w._index_build = {'mode': mode, 'clock': genizah_app.BuildClock(), 'at_exit': at_exit}
    return start


@pytest.fixture(autouse=True)
def _no_modal_boxes():
    """A path a mutation opens must fail, not block on a real box offscreen."""
    with patch.object(QMessageBox, 'information'), patch.object(QMessageBox, 'critical'),             patch.object(QMessageBox, 'question', return_value=QMessageBox.StandardButton.No):
        yield


@pytest.fixture
def at_exit(home, tmp_path):
    """A window whose index has the exit answer recorded, a corpus file to build from, room
    on the disk, and a build that is only recorded, never run."""
    w = _window()
    w.show()
    genizah_core.save_app_config({GenizahGUI._REBUILD_ON_EXIT_KEY: w._index_identity()})
    corpus = tmp_path / "Transcriptions.txt"
    corpus.write_text("x", encoding="utf-8")
    w.started, w.closed = [], []
    w._close_result_dialog = lambda: None
    w.close = lambda: w.closed.append(1) or True
    w.index_rebuild_bar = genizah_app.IndexRebuildBar(w)
    w._start_index_build = _record_start(w)
    with patch.object(Config, 'FILE_V8', str(corpus)), \
            patch.object(genizah_app, 'plan_build', return_value=_ROOM):
        yield w
    QApplication.instance().setQuitOnLastWindowClosed(True)
    dlg = getattr(w, '_exit_rebuild_progress', None)
    if dlg is not None:
        dlg.canceled.disconnect()          # closing it is Cancel, which shows it again until the build has stopped:
        dlg.close()                        # a modal window over every test after this one


def test_the_close_hides_the_window_and_runs_the_build_in_its_own_window(at_exit, english):
    w = at_exit
    event = _Event()
    assert w._defer_close_for_index_rebuild(event) is True
    assert event.ignored and w.isHidden()
    assert w.started == [('beside', True)]
    dlg = w._exit_rebuild_progress
    assert dlg is not None and dlg.isVisible()
    assert dlg.labelText().startswith("Rebuilding the search index before closing: 0%, estimating the time left.")
    assert "Cancel keeps the index you have" in dlg.labelText()
    assert QApplication.instance().quitOnLastWindowClosed() is False
    # The answer is spent by this close: a crash now cannot run the build at every close.
    assert _config().get(GenizahGUI._REBUILD_ON_EXIT_KEY) is None
    # A second close while the window is up only waits.
    again = _Event()
    assert w._defer_close_for_index_rebuild(again) is True and again.ignored
    assert w.started == [('beside', True)]
    # Progress goes to that window.
    w._index_build['clock'].started -= 120
    w.on_index_progress(5000, 10000)
    assert dlg.value() == 27 and "27%, about " in dlg.labelText()


def test_when_the_build_ends_the_close_goes_ahead_and_the_program_quits(at_exit):
    w = at_exit
    w._defer_close_for_index_rebuild(_Event())
    with patch.object(QApplication, 'quit') as quit_:
        w.on_index_cancelled()                     # or finished, or failed: the same way out
    assert w.closed == [1] and quit_.call_count == 1
    assert w._exit_rebuild_progress is None and w._exit_rebuild_done
    assert w._defer_close_for_index_rebuild(_Event()) is False      # the close goes through now


def test_cancel_in_the_exit_window_asks_the_build_to_stop_and_keeps_the_index(at_exit, english):
    w = at_exit
    w._defer_close_for_index_rebuild(_Event())

    class _Th:
        cancelled = False

        def isRunning(self):
            return True

        def request_cancel(self):
            self.cancelled = True

    w.ithread = _Th()
    dlg = w._exit_rebuild_progress
    dlg.findChild(QPushButton).click()                         # the Cancel button (the window's X does the same)
    assert w.ithread.cancelled
    assert dlg.labelText() == "Cancelling... the index you have is kept."
    # QProgressDialog hid itself on Cancel; the window comes back, without the button,
    # and keeps saying so through the ticks until the build has stopped.
    QApplication.instance().processEvents()
    assert dlg.isVisible() and dlg.findChild(QPushButton) is None
    w._index_build['clock'].started -= 120
    w.on_index_progress(9000, 10000)
    assert dlg.labelText() == "Cancelling... the index you have is kept." and dlg.value() == 49


def test_cancel_while_the_install_waits_for_a_search_discards_the_staged_build(at_exit, english):
    # The thread had finished and _install_staged_index was
    # retrying behind a running search; Cancel requested nothing and the retry swapped.
    w = at_exit
    w._defer_close_for_index_rebuild(_Event())

    class _Done:
        def isRunning(self):
            return False

        def request_cancel(self):
            raise AssertionError("nothing to cancel on a finished thread")

    w.ithread = _Done()
    with patch.object(genizah_app, 'discard_staged_index') as discard, \
            patch.object(QApplication, 'quit') as quit_:
        w._exit_rebuild_progress.findChild(QPushButton).click()
    discard.assert_called_once_with(Config.INDEX_DIR, Config.BROWSE_MAP)
    assert w.closed == [1] and quit_.call_count == 1 and w._index_build is None


def test_a_build_already_running_at_close_moves_to_the_exit_window(at_exit, english):
    w = at_exit
    genizah_core.save_app_config({GenizahGUI._REBUILD_ON_EXIT_KEY: None})
    w._start_index_build('inplace')
    w.index_rebuild_bar.begin('inplace')
    event = _Event()
    assert w._defer_close_for_index_rebuild(event) is True and event.ignored
    assert w.started == [('inplace', False)] and w._index_build['at_exit'] is True
    assert not w.index_rebuild_bar.isVisibleTo(w)
    dlg = w._exit_rebuild_progress
    assert "cannot be cancelled" in dlg.labelText()
    assert dlg.findChild(QPushButton) is None                  # no Cancel: its index is already gone


@pytest.mark.parametrize('why', ['no-room', 'current', 'no-corpus'])
def test_the_exit_build_is_skipped_and_the_answer_spent_when_it_cannot_run_safely(at_exit, why):
    w = at_exit
    if why == 'current':
        w.searcher = _Engine(True)
    patches = []
    if why == 'no-room':
        patches.append(patch.object(genizah_app, 'plan_build', return_value=_NO_ROOM))
    if why == 'no-corpus':
        patches.append(patch.object(Config, 'FILE_V8', str(Path(Config.FILE_V8).parent / "missing.txt")))
    for p in patches:
        p.start()
    try:
        event = _Event()
        assert w._defer_close_for_index_rebuild(event) is False
    finally:
        for p in patches:
            p.stop()
    assert not event.ignored and w.started == [] and not w.isHidden()
    assert _config().get(GenizahGUI._REBUILD_ON_EXIT_KEY) is None
    if why != 'current':
        w._offer_index_rebuild()                               # the offer comes back next start
        assert w.asked == [1]


def test_an_exit_answer_recorded_with_the_folder_still_runs_the_build(at_exit, home):
    """Earlier versions named the folder too; the answer they recorded is still this index's."""
    w = at_exit
    stamp = int(os.path.getmtime(home / "meta.json"))
    genizah_core.save_app_config({GenizahGUI._REBUILD_ON_EXIT_KEY: f"{os.path.join('C:', 'Old', 'tantivy_db')}|{stamp}"})
    event = _Event()
    assert w._defer_close_for_index_rebuild(event) is True
    assert w.started == [('beside', True)]


def test_no_exit_build_without_the_answer(at_exit):
    w = at_exit
    genizah_core.save_app_config({GenizahGUI._REBUILD_ON_EXIT_KEY: 'another index'})
    event = _Event()
    assert w._defer_close_for_index_rebuild(event) is False and not event.ignored
    assert w.started == [] and not w.isHidden()


def test_a_failed_exit_build_reports_and_then_the_close_goes_ahead(at_exit):
    w = at_exit
    w._defer_close_for_index_rebuild(_Event())
    order = []
    with patch.object(QMessageBox, 'critical', side_effect=lambda *a: order.append('message')),             patch.object(QApplication, 'quit', side_effect=lambda: order.append('quit')):
        w.close = lambda: order.append('close') or True
        w.on_index_error("disk full")
    assert order == ['message', 'close', 'quit']
    assert w._exit_rebuild_progress is None and w._index_build is None



# --- not enough room: the offer can move the data (board 9) ---------------------------------
# Without room to build beside the index, the offer also says the data can go to a drive with
# more room, with "Move the data to another drive...", which asks for the move as Settings does.
# With room, or where no move can be asked for, the offer is as it was.

_MOVE = "Move the data to another drive..."
_OFFER = "Or move the research data to a drive with more room."


def test_without_room_the_offer_can_move_the_data(home, english):
    w = _window()
    with patch.object(genizah_app, 'plan_build', return_value=_NO_ROOM), \
            patch.object(genizah_app.data_move_ask, 'can_offer', return_value=True) as can:
        box, buttons = GenizahGUI._rebuild_offer_box(w)
    assert can.call_args[0][0] == Config.INDEX_DIR
    assert {b.text() for b in box.buttons()} == {"Rebuild now", _MOVE, "Later"}
    assert box.buttonRole(buttons['move']) == QMessageBox.ButtonRole.ActionRole
    assert _OFFER in box.informativeText() and "rebuilds it in place" in box.informativeText()
    assert box.defaultButton() is buttons['later']


@pytest.mark.parametrize('plan, offer', [(_ROOM, True), (_NO_ROOM, False)])
def test_with_room_or_no_move_to_ask_for_the_offer_has_no_move(home, english, plan, offer):
    w = _window()
    with patch.object(genizah_app, 'plan_build', return_value=plan), \
            patch.object(genizah_app.data_move_ask, 'can_offer', return_value=offer):
        box, buttons = GenizahGUI._rebuild_offer_box(w)
    assert 'move' not in buttons and _MOVE not in {b.text() for b in box.buttons()}
    assert _OFFER not in box.informativeText()


def test_the_move_button_is_the_move_answer(home):
    w = _window()
    real_make = GenizahGUI._rebuild_offer_box

    def make(self):
        box, buttons = real_make(self)
        box._chosen = buttons['move']
        return box, buttons

    with patch.object(genizah_app, 'plan_build', return_value=_NO_ROOM), \
            patch.object(genizah_app.data_move_ask, 'can_offer', return_value=True), \
            patch.object(QMessageBox, 'exec', lambda box: None), \
            patch.object(QMessageBox, 'clickedButton', lambda box: box._chosen), \
            patch.object(GenizahGUI, '_rebuild_offer_box', make):
        assert GenizahGUI._ask_rebuild(w) == 'move'


def test_the_move_answer_asks_for_the_move_and_records_nothing(home):
    """Moved, the next start offers the rebuild again, now with room; not moved, it is asked
    again too, since neither Later nor Rebuild when I exit was answered."""
    w = _window(answer='move')
    asked, restarts = [], []
    with patch.object(genizah_app.data_move_ask, 'ask',
                      side_effect=lambda parent, **kw: asked.append((parent, kw)) or 'cancelled'), \
            patch.object(genizah_app.data_move_ask, 'restart_program',
                         side_effect=lambda dialog, window: restarts.append((dialog, window)) or True):
        w._offer_index_rebuild()
        assert len(asked) == 1 and asked[0][0] is w
        assert asked[0][1]['restart']() is True
    assert restarts == [(None, w)], "the program closes as it does for the language change"
    assert w.rebuilds == []
    cfg = _config()
    assert GenizahGUI._REBUILD_LATER_KEY not in cfg and GenizahGUI._REBUILD_ON_EXIT_KEY not in cfg
    with patch.object(genizah_app.data_move_ask, 'ask', return_value='cancelled'):
        w._offer_index_rebuild()
    assert w.asked == [1, 1]
