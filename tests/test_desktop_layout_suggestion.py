# -*- coding: utf-8 -*-
"""The desktop Search tab's "Did you mean <Hebrew>?", as the website's
/search offers it.

Pinned here, with the window's real methods over a real QLabel: after a text
search that found nothing, a query typed with the keyboard on the English layout
(``dcuk``) is offered back as Hebrew (גבול) -- only when the engine's
``words_occur`` says the corpus has the words, asked off the UI thread; not for a
search that was not a text search, nor once another search has started or the
search was reset; and the Hebrew, clicked, runs as if typed. In both languages:
the Hebrew sentence glues the preposition to the word. Since v12.0.0 the line also carries
the search's other offers under it (desktop/empty_search_offers.py, its own tests in
tests/test_desktop_empty_search_offers.py); the catalogue's count is asked for whenever the
catalogue is among them, "Did you mean" or not (recorded here, never run).
"""

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QComboBox, QLabel, QLineEdit, QWidget

import genizah_core
import genizah_app
from genizah_app import GenizahGUI, _SOURCE_CHOICES

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


class _Searcher:
    def __init__(self, known):
        self.known = known
        self.asked = []

    def words_occur(self, query):
        self.asked.append(query)
        return query in self.known


class _Window(QWidget):
    _offer_layout_suggestion = GenizahGUI._offer_layout_suggestion
    _on_layout_suggestion_checked = GenizahGUI._on_layout_suggestion_checked
    _show_layout_suggestion = GenizahGUI._show_layout_suggestion
    _hide_layout_suggestion = GenizahGUI._hide_layout_suggestion
    _take_layout_suggestion = GenizahGUI._take_layout_suggestion
    _layout_suggestion_worker_done = GenizahGUI._layout_suggestion_worker_done
    _translations_ready = GenizahGUI._translations_ready
    _with_narrowed_sources_prefix = GenizahGUI._with_narrowed_sources_prefix

    def __init__(self, known=("גבול",)):
        super().__init__()
        self.searcher = _Searcher(set(known))
        self.query_input = QLineEdit(self)
        self.layout_suggestion_label = QLabel(self)
        self.layout_suggestion_label.setTextFormat(Qt.TextFormat.RichText)
        self.layout_suggestion_label.setVisible(False)
        self._layout_suggestion = None
        self._run_seq = 0
        self.is_searching = False
        self.searches = []
        self.catalog_offers = []          # the catalogue counts asked for (_record_catalog_counts)
        self._catalog_offered = True
        # The narrowed-Transcriptions offer: a real combo, the run's own
        # recorded choice (_last_search_params), as the window carries it.
        self.sources_combo = QComboBox(self)
        for key, label in _SOURCE_CHOICES:
            self.sources_combo.addItem(label, key)
        self._search_sources_choice = "all"
        self._last_search_params = None

    def finished_zero(self, query, text_search=True, mode='exact'):
        """What start_search and on_search_finished do for a run that found nothing."""
        self._run_seq += 1
        self._layout_offer = (self._run_seq, query, mode) if text_search else None
        self._offer_layout_suggestion()
        for worker in list(getattr(self, '_layout_suggestion_workers', ())):
            assert worker.wait(5000)
        QApplication.processEvents()      # the workers' queued signals
        self.last_worker_gone = not getattr(self, '_layout_suggestion_workers', set())

    def toggle_search(self):
        self.searches.append(self.query_input.text())


@pytest.fixture(autouse=True)
def _record_catalog_counts(monkeypatch):
    """The catalogue's count is recorded on the window, not counted (no catalogue here)."""
    import desktop.empty_search_offers as offers
    monkeypatch.setattr(offers, 'count_catalog',
                        lambda window, run_id, query: window.catalog_offers.append((run_id, query)))
    monkeypatch.setattr(offers, '_passage_offered', lambda: False)


def _did_you_mean_line(w):
    """The line's first part: "Did you mean <Hebrew>?" (the offers follow after <br>)."""
    return w.layout_suggestion_label.text().split('<br>')[0]


def _offers_only(w):
    """The line shows the offers and nothing else: no "Did you mean", no other choices."""
    text = w.layout_suggestion_label.text()
    return text.startswith('Search again in:') or text.startswith('חיפוש חוזר במצב:')


@pytest.fixture(params=["en", "he"])
def lang(request, monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", request.param)
    return request.param


def test_a_wrong_layout_query_is_offered_as_hebrew(lang):
    w = _Window()
    w.finished_zero("dcuk")
    assert w.searcher.asked == ["גבול"]
    assert not w.layout_suggestion_label.isHidden()
    text = _did_you_mean_line(w)
    assert '<a href="layout">גבול</a>' in text
    if lang == "he":
        assert text == 'האם התכוונתם ל<a href="layout">גבול</a>?'
    else:
        assert text == 'Did you mean <a href="layout">גבול</a>?'


def test_the_worker_is_an_index_reader_only_while_it_runs():
    """_index_readers_busy reads _layout_suggestion_worker: it is dropped when
    the thread ends, so the install never waits on, or touches, a deleted one."""
    w = _Window()
    w.finished_zero("dcuk")
    assert w.last_worker_gone


def test_every_running_check_is_an_index_reader():
    """Two zero-result searches in a row: the first check, still running after
    the second has ended, still holds the index swap; when it ends, nothing does.
    The real _index_readers_busy."""
    import threading
    gate = threading.Event()
    w = _Window()
    w._index_readers_busy = GenizahGUI._index_readers_busy.__get__(w)
    w._export_running = GenizahGUI._export_running.__get__(w)
    slow =_Searcher({"גבול"})
    slow.words_occur = lambda q: gate.wait(5)                 # the first check blocks
    w.searcher = slow
    w._run_seq = 1
    w._layout_offer = (1, "dcuk", "exact")
    w._offer_layout_suggestion()
    (first,) = w._layout_suggestion_workers
    w.searcher = _Searcher({"גבול"})
    w._run_seq = 2
    w._layout_offer = (2, "dcuk", "exact")
    w._offer_layout_suggestion()
    (second,) = w._layout_suggestion_workers - {first}
    assert second.wait(5000)
    QApplication.processEvents()                              # the second's finished()
    assert w._layout_suggestion_workers == {first} and first.isRunning()
    assert w._index_readers_busy() == ['layout suggestion']
    gate.set()
    assert first.wait(5000)
    QApplication.processEvents()
    assert w._layout_suggestion_workers == set()
    assert w._index_readers_busy() == []


def test_the_hebrew_clicked_runs_it_as_if_typed(lang):
    w = _Window()
    w.finished_zero("dcuk")
    w.layout_suggestion_label.linkActivated.connect(w._take_layout_suggestion)
    w.layout_suggestion_label.linkActivated.emit("layout")
    assert w.query_input.text() == "גבול"
    assert w.searches == ["גבול"]
    assert w.layout_suggestion_label.isHidden()


def test_nothing_offered_when_the_corpus_lacks_the_words(lang):
    w = _Window(known=())
    w.finished_zero("dcuk")
    assert w.searcher.asked == ["גבול"]
    assert _offers_only(w), w.layout_suggestion_label.text()   # no "Did you mean"


@pytest.mark.parametrize("query", ["ts 20.57", "hello123", "גבול", "q"])
def test_nothing_asked_when_the_query_spells_no_hebrew(query):
    w = _Window()
    w.finished_zero(query)
    assert w.searcher.asked == []
    assert _offers_only(w), w.layout_suggestion_label.text()   # no "Did you mean"
    assert w.catalog_offers == [(1, query)]       # the catalogue's count is asked for


def test_nothing_offered_after_a_search_that_was_not_a_text_search():
    w = _Window()
    w.finished_zero("dcuk", text_search=False)
    assert w.searcher.asked == []
    assert w.layout_suggestion_label.isHidden()


def test_an_answer_for_an_older_search_is_dropped():
    w = _Window()
    w._run_seq = 5
    w._on_layout_suggestion_checked(4, "גבול", True)       # a newer run started
    assert w.layout_suggestion_label.isHidden()
    w.is_searching = True
    w._on_layout_suggestion_checked(5, "גבול", True)       # running now
    assert w.layout_suggestion_label.isHidden()
    w.is_searching = False
    w._layout_cleared_run = 5                                # New Search since
    w._on_layout_suggestion_checked(5, "גבול", True)
    assert w.layout_suggestion_label.isHidden()


def test_no_check_without_the_engines_words_occur():
    w = _Window()
    w.searcher = object()                                    # an engine without the check
    w.finished_zero("dcuk")
    assert _offers_only(w), w.layout_suggestion_label.text()
    assert w.catalog_offers == [(1, "dcuk")]


class _ZeroResultHost:
    """The real on_search_finished and reset_ui over stand-in widgets (as
    tests/test_search_cutoff_empty_status.py drives them): any other attribute
    is a no-op callable."""

    on_search_finished = GenizahGUI.on_search_finished
    reset_ui = GenizahGUI.reset_ui
    _run_left_matches_out = GenizahGUI._run_left_matches_out
    _forget_responsa_notes = GenizahGUI._forget_responsa_notes
    _downgrade_note = GenizahGUI._downgrade_note

    def __init__(self, cancelled=False):
        from types import SimpleNamespace
        self._layout_offer = (1, "dcuk", "exact")
        self._search_was_cancelled = cancelled
        self._search_cutoff = None
        self._refine_mode = False
        self._restoring_session = False
        self._results_table_generation = 0      # on_search_finished advances it (GS-11)
        self._pause_search = SimpleNamespace(elapsed=lambda now: 1.0, state='running')
        self.export_buttons = []
        self.offered = []

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return _NoOp()

    def _offer_layout_suggestion(self):
        self.offered.append(self._layout_offer)


class _NoOp:
    def __call__(self, *a, **k):
        return None

    def __getattr__(self, name):
        return _NoOp()


def test_a_completed_zero_result_search_reaches_the_offer():
    """reset_ui -- which every exit of a search passes through, the zero-result
    one first -- leaves the pending offer alone: only New (_reset_search) and
    the next start_search clear it."""
    host = _ZeroResultHost()
    host.on_search_finished([])
    assert host.offered == [(1, "dcuk", "exact")]


def test_a_stopped_search_with_no_results_offers_nothing():
    host = _ZeroResultHost(cancelled=True)
    host.on_search_finished([])
    assert host.offered == []


def test_the_line_sits_in_the_results_box():
    """Where the rows would be: in the results table's
    viewport, under the column headers, not in the status row."""
    from PyQt6.QtWidgets import QTableWidget

    class _Builder(QWidget):
        _install_layout_suggestion = GenizahGUI._install_layout_suggestion
        _take_layout_suggestion = GenizahGUI._take_layout_suggestion

    host = _Builder()
    table = QTableWidget(0, 3, host)
    label = host._install_layout_suggestion(table)
    assert label.parentWidget() is table.viewport()
    assert label.isHidden()
    host.resize(800, 400)
    table.resize(800, 400)
    host.show()
    label.setText("Did you mean x?")
    label.setVisible(True)
    QApplication.processEvents()
    assert label.isVisible()
    assert label.geometry().top() == 0 and label.width() > 0


def test_the_window_builds_the_label_and_resets_it():
    """The real window wires the label (hidden until offered) and its reset."""
    import inspect
    src = inspect.getsource(GenizahGUI._reset_search)
    assert "_hide_layout_suggestion(self)" in src and "_layout_cleared_run" in src
    finished = inspect.getsource(GenizahGUI.on_search_finished)
    assert "self._offer_layout_suggestion()" in finished


# --- A narrowed Transcriptions choice offers the other choices ----------

@pytest.fixture(autouse=True)
def _english_for_the_narrowed_offer(monkeypatch):
    """Only the narrowed-offer tests below read the shown text in English; every other test in
    this file asserts on structure or on both languages explicitly (``lang``)."""
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    monkeypatch.setattr(genizah_app, "CURRENT_LANG", "en", raising=False)


def test_a_narrowed_choice_offers_the_other_choices_when_nothing_matches():
    """_narrowed_sources_try_links / _offer_layout_suggestion: a run with a choice other than
    All that found nothing offers every other choice (_visible_source_choices), All first, the
    one that ran left out -- shown right away, no worker needed (unlike "Did you mean")."""
    w = _Window()
    w._last_search_params = {"sources": "editions"}
    w.finished_zero("hello123")                     # spells no Hebrew: no "Did you mean" worker
    text = w.layout_suggestion_label.text()
    assert "No matches with this choice of transcriptions." in text and "Try:" in text
    assert text.index('<a href="sources:all">All</a>') < text.index('<a href="sources:automatic">')
    assert '<a href="sources:automatic">Automatic only</a>' in text
    assert '<a href="sources:editions">' not in text, "the choice that ran was offered back"
    assert not w.layout_suggestion_label.isHidden()
    assert w.catalog_offers == [(1, "hello123")]     # the catalogue offer still follows


def test_nothing_narrowed_when_the_run_used_all():
    w = _Window()
    w._last_search_params = {"sources": "all"}
    w.finished_zero("hello123")
    assert _offers_only(w), w.layout_suggestion_label.text()   # the offers alone: no other choices


def test_the_narrowed_offer_and_did_you_mean_show_together():
    """The catalogue offer is kept beside the other choices -- and the same for "Did you mean":
    _with_narrowed_sources_prefix keeps the narrowed offer above it, not replaced by it."""
    w = _Window()
    w._last_search_params = {"sources": "editions"}
    w.finished_zero("dcuk")
    text = w.layout_suggestion_label.text()
    assert "No matches with this choice of transcriptions." in text
    assert '<a href="layout">גבול</a>' in text
    assert text.index("No matches with this choice") < text.index('<a href="layout">')


def test_clicking_another_choice_sets_the_combo_and_reruns():
    w = _Window()
    w._last_search_params = {"sources": "editions"}
    w.query_input.setText("hello123")
    w.finished_zero("hello123")
    w.layout_suggestion_label.linkActivated.connect(w._take_layout_suggestion)
    w.layout_suggestion_label.linkActivated.emit("sources:automatic")
    assert w.sources_combo.currentData() == "automatic"
    assert w.searches == ["hello123"]                 # toggle_search ran again
    assert w.layout_suggestion_label.isHidden()


def test_an_unknown_or_already_running_click_does_nothing():
    w = _Window()
    w._last_search_params = {"sources": "editions"}
    w.finished_zero("hello123")
    w._take_layout_suggestion("sources:bogus")
    assert w.sources_combo.currentData() == "all" and w.searches == []
    w.is_searching = True
    w._take_layout_suggestion("sources:automatic")
    assert w.sources_combo.currentData() == "all" and w.searches == []
