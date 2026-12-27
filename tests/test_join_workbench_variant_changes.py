# -*- coding: utf-8 -*-
"""Joins Lab searches with Basic's Num Changes (x1-x3), whatever the last main-window
search left in the shared value (the website's Joins Lab does
the same).

Since Num Changes acts on Variants search (25ed814e), a main-window search sets the
shared ``variant_max_changes`` to its level's value. The Joins Lab window searched
with ``app.searcher`` as it was, so after a Maximum x3 search every Joins search -- this
side, the other side of the leaf, a search restored with the window -- ran at
x3 instead of Basic's x1.

A real JoinWorkbenchWindow and its real JoinCandidatePane. The SearchThread and the
other-side worker are the real classes, run on this thread (start() calls run()); the
engine is a stub with a real VariantManager that records, at each search, the x1-x3
its variant manager expands with and the shared value at that moment: a Joins search
runs on a view of the engine of its own and writes nothing shared.
"""
import sys
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.gui  # a real window: gui bucket only

from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from joins_lab_desktop import english, make_lab, opened, result_row  # noqa: E402

THIS_SIDE = "אבגד"
OTHER_SIDE = "הוזח"


class _Engine:
    """Records (query, mode, the x1-x3 the search expands with, the shared x1-x3)."""

    def __init__(self, settings):
        from shared.variants import VariantManager
        self.settings, self.ran = settings, []
        self.var_mgr = VariantManager(settings)

    def execute_search(self, query, mode, gap, **kw):
        self.ran.append((query, mode, self.var_mgr._max_changes_setting(2),
                         self.settings.variant_max_changes))
        return [result_row(5, page=page) for page in (3, 4)]

    def get_browse_page(self, sid, p_num=None, **kw):
        return {"text": "", "total_pages": 10, "p_num": p_num}


@pytest.fixture
def lab_of(monkeypatch):
    english(monkeypatch)
    from desktop import gui_threads, joins_pane, joins_workers
    labs = []

    class SyncSearchThread(gui_threads.SearchThread):
        def start(self):
            self.run()          # same thread: its signals are delivered directly

    class SyncCrossSideWorker(joins_workers.CrossSideWorker):
        def start(self):
            self.run()

    def make():
        # The main window's last search was Maximum at x3; Basic is x1.
        settings = SimpleNamespace(
            variant_max_changes=3,
            variant_max_changes_by_preset={"basic": 1, "extended": 2, "maximum": 3})
        lab = make_lab(monkeypatch, lab_engine=SimpleNamespace(settings=settings), searcher=_Engine(settings))
        monkeypatch.setattr(joins_pane, "SearchThread", SyncSearchThread)
        monkeypatch.setattr(joins_pane, "CrossSideWorker", SyncCrossSideWorker)
        lab.set_anchor(opened(1))
        labs.append(lab)
        return lab, lab._app.searcher, settings
    yield make
    for lab in labs:
        lab.close()


@pytest.fixture
def lab(lab_of):
    return lab_of()


def _ask(window, kind="variants", other=False):
    """The reader types the words, with spelling variants, and the other side's when asked, and presses Find."""
    find, form = window.pane.find, window.pane.find.search_form
    find.choose("text")
    form.simple.box.setText(THIS_SIDE)
    form.simple.kind.choose(kind)
    form.set_other_on(other)
    if other:
        form.other.lines[0].box.setText(OTHER_SIDE)
    find.press_find()


def _ran(engine):
    """(which side, x1-x3) of each search; the shared value stays the main
    window's x3 while each one runs."""
    assert [shared for *_, shared in engine.ran] == [3] * len(engine.ran), "shared value written"
    return [("this" if THIS_SIDE in q else "other" if OTHER_SIDE in q else q, x) for q, _mode, x, _shared in engine.ran]


@pytest.mark.parametrize("kind", ["variants", "fuzzy"])
def test_a_joins_search_runs_with_basics_changes(lab, kind):
    window, engine, settings = lab
    _ask(window, kind)
    assert _ran(engine) == [("this", 1)]
    assert settings.variant_max_changes == 3, "the main window's value is not touched"


def test_a_restored_joins_search_runs_with_basics_changes(lab_of):
    window, _engine, _settings = lab_of()
    _ask(window)
    again, engine, settings = lab_of()
    again.restore_state(window.to_state())
    for _ in range(20):
        APP.processEvents()
    assert _ran(engine) == [("this", 1)]
    assert settings.variant_max_changes == 3


def test_the_other_side_of_the_leaf_runs_with_basics_changes(lab):
    window, engine, settings = lab
    _ask(window, other=True)
    assert _ran(engine) == [("this", 1), ("other", 1)]
    assert settings.variant_max_changes == 3


def test_basics_value_is_read_at_each_search(lab):
    """A Settings change while the window is open applies to its next search."""
    window, engine, settings = lab
    _ask(window)
    settings.variant_max_changes_by_preset = {"basic": 2, "extended": 2, "maximum": 3}
    _ask(window)
    assert _ran(engine) == [("this", 1), ("this", 2)]
    assert settings.variant_max_changes == 3
