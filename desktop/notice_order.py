# -*- coding: utf-8 -*-
"""One bar at a time over the tabs, and when a start's bars are asked for.

The tour comes first, then a version to install, What's New, the usage-statistics question and the
tip. A bar that is shown while an earlier one is up waits, hidden, and comes when that one goes
(``OneAtATime``); its owner shows and hides it as if it were alone. The tip is the exception: at a start
with another bar up none is asked for, and it comes when What's New is closed; asked for in Settings, it is
in sight at once, before the others (``put_first``). For as long as a
double-click takes after a change, no bar heeds the mouse: the new one's close button is where the
other's was, and the second click would hit it. The new one is there at once all the same, or the
window's own buttons would move up under that click.

``begin`` asks for a start's bars once the window has settled, and the check for a new version has
answered and the data that opens in the background is open (What's New asks which is here), or
they have taken too long: the question may be asked only a few times, so it must not be
spent under another bar. The index's line (``desktop/index_rebuild_bar.py``) is a running job's, not
a notice, and is not held.
"""
from __future__ import annotations

import logging

from PyQt6.QtCore import QEvent, QObject, Qt, QTimer
from PyQt6.QtWidgets import QApplication

logger = logging.getLogger("genizah." + __name__)

#: How long after the start the bars are asked for, how long they wait after that at most, and how
#: often they look, in ms.
SETTLED_MS, CHECK_MS, LOOK_MS = 1500, 4000, 200


class OneAtATime(QObject):
    """Of *bars*, the most important first, only the first one asked for is in sight."""

    def __init__(self, parent: QObject, *bars):
        super().__init__(parent)
        self._bars = bars
        self._asked: set = set()
        self._arranging = False
        self._up = None                     # the bar in sight
        self._ahead = None                  # the one the user has just asked for (put_first)
        self._deaf = QTimer(self, singleShot=True)
        self._deaf.timeout.connect(self._heed_mouse)
        for bar in bars:
            bar.installEventFilter(self)

    def eventFilter(self, bar, event):  # noqa: N802 - Qt API
        if not self._arranging and event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent):
            if event.type() == QEvent.Type.ShowToParent:
                if bar not in self._asked:
                    self._ahead = None      # what is asked for later takes its own place again
                self._asked.add(bar)
            else:
                self._gone(bar)
            self._arrange()
        return False

    def _gone(self, bar) -> None:
        self._asked.discard(bar)
        if bar is self._ahead:
            self._ahead = None

    def put_first(self, bar) -> None:
        """*bar*, just asked for by the user, is in sight now, until it goes or another bar is asked for:
        those that are up or wait come after it."""
        self._ahead = bar
        self._arrange()

    def any(self) -> bool:
        """Some bar is up, or waits."""
        return bool(self._asked)

    def drop(self, bar) -> None:
        """Hide *bar*, also when it waits: hiding a hidden widget says nothing to anyone."""
        self._gone(bar)
        self._arrange()

    def _first(self):
        if self._ahead in self._asked:
            return self._ahead
        return next((bar for bar in self._bars if bar in self._asked), None)

    def _arrange(self) -> None:
        first = self._first()
        self._arranging = True
        try:
            for bar in self._bars:
                if bar is not first and not bar.isHidden():
                    bar.hide()
            if first is not None and first.isHidden():
                first.show()
        finally:
            self._arranging = False
        if first is not self._up:
            if self._up is not None:
                self._heed_mouse(False)
                self._deaf.start(QApplication.doubleClickInterval())
            self._up = first

    def _heed_mouse(self, heed: bool = True) -> None:
        for bar in self._bars:
            bar.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents, not heed)


def begin(window) -> None:
    """Ask for this start's bars, in a while (see the module)."""
    _Start(window).start(SETTLED_MS)


class _Start(QTimer):
    def __init__(self, window):
        super().__init__(window, singleShot=True)
        self._window, self._waited = window, 0
        self.timeout.connect(self._look)

    def _look(self):
        window = self._window
        threads = (getattr(window, name, None) for name in ('update_thread', '_shelf_tree_opener'))
        busy = (getattr(window, '_passage_load_in_flight', False)
                or any(thread is not None and thread.isRunning() for thread in threads))
        if busy and self._waited < CHECK_MS:
            self._waited += LOOK_MS
            self.start(LOOK_MS)
            return
        try:
            window.whats_new.offer()
        except Exception:  # noqa: BLE001 - the news never stops a start
            logger.exception("What's New could not be offered")
        window._maybe_show_telemetry_reask()
        window._maybe_show_startup_tip()
        self.deleteLater()
