# -*- coding: utf-8 -*-
"""The main window's line while the program prepares new texts for the search by itself
(desktop/index_rebuild_bar.py, ``PreparingBar``): what it says of a build of each of the two indexes
(desktop/editions_index.py, desktop/readings_index.py), when it shows and when it goes.

The two lifecycles are stand-ins here with the same signals; tests/test_desktop_editions_index.py and
tests/test_desktop_readings.py follow real builds with the same bar.
"""
import ast
import os
from pathlib import Path

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QObject, pyqtSignal  # noqa: E402
from PyQt6.QtWidgets import QApplication, QWidget  # noqa: E402

import genizah_core  # noqa: E402
from desktop import theme  # noqa: E402
from desktop.index_rebuild_bar import PreparingBar  # noqa: E402
from shared.genizah_translations import TRANSLATIONS  # noqa: E402
from shared.index_build_progress import EDITIONS_WEIGHTS, READINGS_WEIGHTS  # noqa: E402

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

_APP = QApplication.instance() or QApplication([])
KEEP_OPEN = "Keep the program open; you can search meanwhile."


class _Index(QObject):
    ticked = pyqtSignal(str, int, int)
    settled = pyqtSignal(str)

    def __init__(self, weights):
        super().__init__()
        self.WEIGHTS = weights


@pytest.fixture
def followed(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")
    host = QWidget()
    bar = PreparingBar(host)
    editions, readings = _Index(EDITIONS_WEIGHTS), _Index(READINGS_WEIGHTS)
    bar.follow(editions, readings)
    yield bar, editions, readings
    host.deleteLater()


def shown(bar):
    return not bar.isHidden()


def test_a_start_that_builds_nothing_shows_nothing(followed):
    bar, editions, readings = followed
    for index in (editions, readings):
        for status in ("checking", "ready", "unavailable", "failed"):
            index.settled.emit(status)
            assert not shown(bar), status


def test_a_build_is_shown_from_its_first_page_to_its_end(followed):
    bar, _editions, readings = followed
    readings.ticked.emit("pages", 0, 1000)
    assert shown(bar) and bar.kind == theme.INFO_KIND and not bar.bar.isHidden()
    assert bar.lbl_msg.text() == ("Preparing the improved transcriptions for search: 0%, "
                                  f"estimating the time left. {KEEP_OPEN}")
    bar._clock.started -= 120                                   # two minutes on, half the pages
    readings.ticked.emit("pages", 500, 1000)
    assert bar.bar.value() == 21
    assert bar.lbl_msg.text().startswith(
        "Preparing the improved transcriptions for search: 21%, about 8 minutes left. ")
    assert bar.lbl_msg.wordWrap()                               # a narrow window shows it whole
    for status in ("built", "waiting", "promoting"):            # built, and waiting for a search to end
        readings.settled.emit(status)
        assert shown(bar) and bar.bar.value() == 21, status
    readings.settled.emit("ready")
    assert shown(bar) and bar.kind == theme.SUCCESS_KIND and bar.bar.isHidden()
    assert bar.lbl_msg.text() == "The improved transcriptions (MiDRASH-Dicta) are ready, and searches include them."
    bar.btn_close.click()
    assert not shown(bar)


def test_one_build_after_the_other(followed):
    """The scholarly transcriptions first, then the improved ones: the second's line takes the first's place,
    and what the first says after that changes nothing."""
    bar, editions, readings = followed
    editions.ticked.emit("fgp", 0, 0)
    assert bar.lbl_msg.text().startswith("Preparing the scholarly transcriptions for search: 0%, ")
    editions.ticked.emit("finish", 0, 0)
    assert bar.bar.value() == 91
    editions.settled.emit("ready")
    assert bar.lbl_msg.text() == "The scholarly transcriptions are ready for search."
    readings.ticked.emit("pages", 0, 10)
    assert bar.kind == theme.INFO_KIND and bar.bar.value() == 0 and not bar.bar.isHidden()
    editions.settled.emit("ready")
    assert bar.lbl_msg.text().startswith("Preparing the improved transcriptions")


def test_the_line_closed_stays_closed_and_the_end_is_still_said(followed):
    bar, _editions, readings = followed
    readings.ticked.emit("pages", 0, 0)
    bar.btn_close.click()
    readings.ticked.emit("pages", 0, 10)                        # the catalogue is loaded, the first page read
    readings.ticked.emit("pages", 5, 10)
    assert not shown(bar)
    readings.settled.emit("built")
    assert not shown(bar)
    readings.settled.emit("ready")
    assert shown(bar) and "are ready" in bar.lbl_msg.text()


@pytest.mark.parametrize("status", ["cancelled", "suspended", "unavailable"])
def test_a_build_put_off_takes_its_line_away(followed, status):
    bar, _editions, readings = followed
    readings.ticked.emit("pages", 0, 10)
    readings.settled.emit(status)
    assert not shown(bar)
    readings.settled.emit("ready")                              # a later start that only opens it
    assert not shown(bar)


def test_a_build_that_failed_says_when_it_is_tried_again(followed):
    bar, editions, _readings = followed
    editions.ticked.emit("fgp", 0, 0)
    editions.settled.emit("failed")
    assert shown(bar) and bar.kind == theme.ACTION_KIND
    assert bar.lbl_msg.text() == ("The scholarly transcriptions could not be prepared for search. "
                                  "The program tries again when it next starts.")


def test_in_hebrew_the_whole_line_is_hebrew(followed, monkeypatch):
    bar, editions, readings = followed
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    said = []
    for index, first in ((editions, "fgp"), (readings, "pages")):
        for end in ("ready", "failed"):
            index.ticked.emit(first, 0, 0)
            said.append(bar.lbl_msg.text())
            index.settled.emit(end)
            said.append(bar.lbl_msg.text())
    assert len(set(said)) == 6
    for line in said:
        rest = line.replace("MiDRASH-Dicta", "")
        assert not any("a" <= c.lower() <= "z" for c in rest), line
    assert TRANSLATIONS[KEEP_OPEN] in said[0]


def test_the_window_has_the_bar_and_gives_it_both_indexes():
    """genizah_app.py: under the other index line, over the tabs; and it follows the two lifecycles."""
    tree = ast.parse((Path(__file__).resolve().parents[1] / "genizah_app.py").read_text(encoding="utf-8"))
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert calls.count("self.preparing_bar.follow(self._editions_index, self._readings_index)") == 1
    in_order = sorted((node.lineno, ast.unparse(node)) for node in ast.walk(tree) if isinstance(node, ast.Call)
                      and ast.unparse(node.func) == "main_layout.addWidget")
    names = [text for _, text in in_order]
    at = names.index("main_layout.addWidget(self.preparing_bar)")
    assert names[at - 1] == "main_layout.addWidget(self.index_rebuild_bar)"
    assert names[at + 1] == "main_layout.addWidget(self.tabs)"
