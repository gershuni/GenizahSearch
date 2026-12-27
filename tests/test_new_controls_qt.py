# -*- coding: utf-8 -*-
"""The dot on a new control of the desktop program (desktop/new_controls.py).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import pytest

pytest.importorskip('PyQt6')
from PyQt6.QtCore import QPoint, Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QComboBox, QHBoxLayout, QPushButton, QWidget  # noqa: E402

from desktop import new_controls  # noqa: E402
from shared.whats_new_tour import PREVIEW_ENV, Stop  # noqa: E402

pytestmark = pytest.mark.gui


class Window(QWidget):
    def __init__(self):
        super().__init__()
        self.press, self.off, self.choose, self.group = QPushButton('Press'), QPushButton('Off'), QComboBox(), QWidget()
        self.off.setEnabled(False)
        self.choose.addItems(['one', 'two'])
        self.part = QPushButton('Part', self.group)
        row = QHBoxLayout(self)
        for control in (self.press, self.off, self.choose, self.group):
            row.addWidget(control)
        self.group.setMinimumSize(self.part.sizeHint())


@pytest.fixture(scope='module')
def qapp():
    return QApplication.instance() or QApplication([])


@pytest.fixture
def cfg(monkeypatch):
    kept = {}
    monkeypatch.delenv(PREVIEW_ENV, raising=False)
    monkeypatch.setattr(new_controls, '_read_app_config', lambda: (dict(kept), None))
    monkeypatch.setattr(new_controls, 'save_app_config', kept.update)
    monkeypatch.setattr(new_controls, '_marked', set())
    return kept


def _stops(*names):
    return [Stop(name, '99.0.0', f'area-{name}', 'browse:x', ('T', 'כ'), ('Text.', 'טקסט.'), mark=(name,))
            for name in names]


@pytest.fixture
def window(qapp, cfg):
    found = Window()
    found.show()
    qapp.processEvents()
    yield found
    found.close()


def _dots(window):
    return [name for name in ('press', 'off', 'choose', 'group')
            if (dot := new_controls.dot_of(getattr(window, name))) is not None and dot.isVisible()]


ALL = _stops('press', 'off', 'choose', 'group', 'elsewhere')


def test_the_dot_goes_with_the_first_use_and_does_not_come_back(qapp, cfg, window):
    size = window.press.sizeHint()
    new_controls.begin(window, ALL)
    assert _dots(window) == ['press', 'choose', 'group'] and window.press.sizeHint() == size
    window.press.click()
    window.part.click()
    QTest.mousePress(window.choose, Qt.MouseButton.LeftButton)
    window.choose.hidePopup()
    qapp.processEvents()
    assert _dots(window) == [] and cfg[new_controls.USED_KEY] == ['press', 'group', 'choose']
    window.off.setEnabled(True)
    assert _dots(window) == ['off']                 # a control that cannot be used has none until it can
    later = Window()
    new_controls.begin(later, ALL)
    later.show()
    assert _dots(later) == []                       # off is not enabled there
    assert new_controls.dot_of(later.off) is not None and new_controls.dot_of(later.press) is None


def test_the_dot_is_in_the_corner_the_reading_ends_at(qapp, window):
    new_controls.begin(window, ALL)
    dot = new_controls.dot_of(window.press)
    assert dot.geometry().topRight() == QPoint(window.press.width() - 1, 0)
    window.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    assert dot.pos() == QPoint(0, 0)
    window.resize(window.width() + 200, window.height())
    window.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
    qapp.processEvents()
    assert dot.geometry().right() == window.press.width() - 1


def test_a_window_built_later_marks_its_own(qapp, cfg, window):
    other = Window()
    new_controls.mark_in(other)
    assert new_controls.dot_of(other.press) is None  # nothing is known before the program settled
    new_controls.begin(window, ALL)
    new_controls.mark_in(other)
    new_controls.mark_in(other)
    other.show()
    assert _dots(other) == ['press', 'choose', 'group'] and len(other.press.children()) == 1


def test_a_preview_keeps_nothing(qapp, cfg, window, monkeypatch):
    cfg[new_controls.USED_KEY] = ['press']
    monkeypatch.setenv(PREVIEW_ENV, '99.0.0')
    new_controls.begin(window, ALL)
    window.press.click()
    assert cfg == {new_controls.USED_KEY: ['press']}


def test_settings_held_by_another_program_mark_nothing(qapp, cfg, window, monkeypatch):
    monkeypatch.setattr(new_controls, '_read_app_config', lambda: ({}, 'busy'))
    new_controls.begin(window, ALL)
    assert _dots(window) == []
