# -*- coding: utf-8 -*-
"""The line at the top of the main window while the search index is rebuilt.

The rebuild's progress bar used to live only in the Settings dialog, so after "Rebuild
now" the main window showed nothing for twenty minutes. This bar sits under the update
bars (``GenizahGUI.init_ui``) and says, in one line, how far the build is, about how long
is left, and whether searching works meanwhile: it does when the build runs beside the
live index (``shared/index_swap.py``), and it does not when the build had to run in
place. Hidden when no build runs.

``PreparingBar`` is the like for the two indexes the program builds by itself after new data has
come: the improved transcriptions' (``desktop/readings_index.py``, about eight minutes) and the
scholarly transcriptions' (``desktop/editions_index.py``, about one).
"""
from functools import partial

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QProgressBar, QPushButton

from desktop import theme
from desktop.widgets.info_bar import InfoBar
from genizah_core import tr
from shared.index_build_progress import BuildClock


def remaining_phrase(minutes):
    """The time part of the line: *minutes* is :meth:`BuildClock.minutes_left`."""
    if minutes is None:
        return tr("estimating the time left")
    if minutes == 0:
        return tr("less than a minute left")
    if minutes == 1:
        return tr("about a minute left")
    return tr("about {} minutes left").format(minutes)


def searching_phrase(mode):
    """What searching does during the build: ``mode`` is ``'beside'`` or anything else
    (an in-place build, which closed the index first)."""
    if mode == 'beside':
        return tr("Searching uses the current index meanwhile.")
    return tr("Searching is unavailable until the build ends.")


def progress_line(percent, minutes, mode, phase=None):
    """The whole line. *phase* ``'commit'`` is the one stretch without ticks (the main
    index's commit and merges), so the line says what the build is doing then."""
    if phase == 'commit':
        head = tr("Rebuilding the search index: {}%, writing it to disk").format(percent)
    else:
        head = tr("Rebuilding the search index: {}%").format(percent)
    return "{}, {}. {}".format(head, remaining_phrase(minutes), searching_phrase(mode))


def small_progress_bar():
    bar = QProgressBar()
    bar.setRange(0, 100)
    bar.setValue(0)
    bar.setTextVisible(False)
    bar.setFixedWidth(theme.BAR_PROGRESS_WIDTH)
    bar.setFixedHeight(theme.BAR_PROGRESS_HEIGHT)
    return bar


class IndexRebuildBar(InfoBar):
    """A notification bar (desktop/widgets/info_bar.py): the sentence and a small progress bar.
    ``begin(mode)`` shows it, ``set_progress(percent, minutes)`` updates it, ``finish()`` hides it.
    ``set_action(text, slot)`` puts a button in place of the progress bar (no index: "Set up the
    research data..."), and the bar says an action is needed; any later sentence or progress
    takes it away, and the bar is information again."""

    def __init__(self, parent=None):
        super().__init__(theme.INFO_KIND, parent)
        self.mode = None
        self.lbl_msg.setTextInteractionFlags(Qt.TextInteractionFlag.NoTextInteraction)
        self.bar = self.add_widget(small_progress_bar())
        self.btn_action = QPushButton()
        self.btn_action.setObjectName('index bar action')
        theme.set_role(self.btn_action, theme.PRIMARY_ROLE)
        self.add_button(self.btn_action)
        self.btn_action.clicked.connect(self._on_action)
        self.btn_action.setVisible(False)
        self._action = None

    def set_action(self, text, slot):
        """A button at the bar's end in place of the progress bar; ``slot()`` runs on a click."""
        self._action = slot
        self.btn_action.setText(text)
        theme.set_role(self.btn_action, theme.PRIMARY_ROLE)    # its least width, for the new label
        self.btn_action.setVisible(True)
        self.bar.setVisible(False)
        self.set_kind(theme.ACTION_KIND)

    def clear_action(self):
        self._action = None
        self.btn_action.setVisible(False)
        self.bar.setVisible(True)
        self.set_kind(theme.INFO_KIND)

    def _on_action(self):
        if self._action is not None:
            self._action()

    def begin(self, mode):
        self.clear_action()
        self.mode = mode
        self.bar.setValue(0)
        self.lbl_msg.setText(progress_line(0, None, mode))
        self.setVisible(True)

    def set_progress(self, percent, minutes, phase=None):
        percent = max(0, min(100, int(percent)))
        self.bar.setValue(percent)
        self.lbl_msg.setText(progress_line(percent, minutes, self.mode, phase))

    def set_message(self, text):
        """A sentence in place of the progress line (waiting for a search to end)."""
        self.clear_action()
        self.lbl_msg.setText(text)

    def finish(self):
        self.clear_action()
        self.mode = None
        self.setVisible(False)


class PreparingBar(InfoBar):
    """New texts on their way into the search: how far their index is, then that they are ready.

    ``follow`` names the two lifecycles; what they say (``ticked``, ``settled``) is all it shows. A start
    that only opens an index shows nothing. The ✕ hides the line of this build; that the texts are
    ready is said all the same, and stays until it is closed: the reader may be away by then."""

    #: The passes between a build and its end (``EditionsIndex.status``): the line stays.
    GOING_ON = ('built', 'waiting', 'promoting', 'retrying', 'checking')

    def __init__(self, parent=None):
        super().__init__(theme.INFO_KIND, parent, wrap=True)       # to keep the program open must be read
        self.lbl_msg.setTextInteractionFlags(Qt.TextInteractionFlag.NoTextInteraction)
        self.bar = self.add_widget(small_progress_bar())
        self.btn_close = self.add_close(tr("Hide this line"))
        self.btn_close.clicked.connect(self._close)
        self._building = None             # the lifecycle whose build is shown
        self._clock = None
        self._closed = False              # the ✕, for this build

    def follow(self, editions, readings):
        for index, doing, ready, failed in (
                (editions, "Preparing the scholarly transcriptions for search: {}%",
                 "The scholarly transcriptions are ready for search.",
                 "The scholarly transcriptions could not be prepared for search. The program tries again when it next starts."),
                (readings, "Preparing the improved transcriptions for search: {}%",
                 "The improved transcriptions (MiDRASH-Dicta) are ready, and searches include them.",
                 "The improved transcriptions (MiDRASH-Dicta) could not be prepared for search. The program tries again when it next starts.")):
            index.ticked.connect(partial(self._on_tick, index, doing))
            index.settled.connect(partial(self._on_settled, index, ready, failed))

    def _on_tick(self, index, doing, phase, done, total):
        first = phase == index.WEIGHTS[0][0] and not done
        if index is not self._building:
            if not first:
                return
            self._building, self._closed = index, False
            self.bar.setVisible(True)
            self.set_kind(theme.INFO_KIND)
        if first:                         # said as the build starts, and again when it has loaded the catalogue
            self._clock = BuildClock(weights=index.WEIGHTS)
        self._clock.update(phase, done, total)
        self.bar.setValue(self._clock.percent())
        self.lbl_msg.setText("{}, {}. {}".format(
            tr(doing).format(self._clock.percent()), remaining_phrase(self._clock.minutes_left()),
            tr("Keep the program open; you can search meanwhile.")))
        self.setVisible(not self._closed)

    def _on_settled(self, index, ready, failed, status):
        if index is not self._building or status in self.GOING_ON:
            return
        self._building = self._clock = None
        self.bar.setVisible(False)
        if status in ('ready', 'failed'):
            self.set_kind(theme.SUCCESS_KIND if status == 'ready' else theme.ACTION_KIND)
            self.lbl_msg.setText(tr(ready if status == 'ready' else failed))
        self.setVisible(status in ('ready', 'failed'))

    def _close(self):
        self._closed = True
        self.setVisible(False)
