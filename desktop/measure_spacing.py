# -*- coding: utf-8 -*-
"""How far apart the lines of writing stand, measured by the reader: a drag straight down across some of them, and the
number of the gaps between them. "Measure it on the image" in the Joins Lab, for a fragment no one has measured
(``JoinWorkbenchWindow.measure_tool``).

It is Measure (``desktop/image_measure.py``) turned to one thing: the same drag, the same way to set the scale from
the ruler in the photograph, which comes first where the scale is not known. It has no button of its own, and a row of
its own under the image. OK, or Enter, hands the distance on and closes it; Escape and Cancel close it.

The sums are ``shared/image_ruler.py``'s. The website's side: ``web/static/js/image_scale.js``.

Tests: tests/test_desktop_measure_spacing.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QPointF, Qt
from PyQt6.QtWidgets import QPushButton

from desktop.browse_bars import Group, QuietLabel, flat
from desktop.image_measure import MARK, Measure, Typed
from desktop.image_scale import ImageScale
from genizah_core import CURRENT_LANG, tr
from shared.image_ruler import fixed, share, spacing_of, typed_gaps
from shared.image_scale import image_scale_enabled

COUNT = "Drag straight down across ten lines or fewer, and type the number of gaps between them."


class MeasureSpacing(Measure):
    """The tool. *take(mm, sys_id)*: what it measured, and on which manuscript."""

    def __init__(self, scale: ImageScale, take: Callable[[float, str], Any],
                 make_room: Optional[Callable[[int], None]] = None) -> None:
        super().__init__(scale, make_room)
        self._take = take
        self._presses = False                               # a press on a line of writing is Measure's
        self.gaps = Typed(self.send, "Number of gaps", 2)
        self.gaps.textChanged.connect(lambda _text: self._draw())

        def button(text: str, act: Callable[[], None]) -> QPushButton:
            made = flat(QPushButton(tr(text)), tip=tr(text), name=tr(text))
            made.setAutoDefault(False)
            made.clicked.connect(lambda _checked=False: act())
            return made
        self.ok = button("OK", self.send)
        self.counting = Group(QuietLabel(tr("Number of gaps"), whole=True), self.gaps, self.ok, button("Cancel", self.turn_off), gap=4)
        self.row.setAccessibleName(tr("Measure it on the image"))
        self.row.buttons.flow.insertWidget(0, self.counting)
        # What to do has a line of its own over them: in the lab's narrow panel it was a column beside the buttons.
        self.row.layout().insertWidget(0, self.row.hint)
        if CURRENT_LANG == "he":        # a full line that ends in a space is drawn that much too far to the left
            self.row.hint.setContentsMargins(6, 0, 0, 0)

    def turn_on(self) -> None:
        """Anew each time it is asked for."""
        self.turn_off()
        self.gaps.clear()
        super().turn_on()

    def _image_changed(self) -> None:
        before = self._of
        super()._image_changed()
        if self._of != before and not sip.isdeleted(self.gaps):
            self.gaps.clear()
        if self.on and self.scale.sure and not self.scale.mm and not self.marking:
            self.start_marking()                            # first the scale

    def set_by_hand(self) -> None:
        marking = self.marking
        super().set_by_hand()
        if marking and not self.marking:                    # the line was the ruler's
            self.line = None
            self._draw()

    def leave_marking(self) -> None:
        self.turn_off()                                     # without a scale there is nothing to measure

    def _end(self, at: QPointF) -> None:
        drag = self._drag
        super()._end(at)
        if drag["moved"] and not self.marking:
            self.gaps.setFocus(Qt.FocusReason.OtherFocusReason)

    # -- the distance --

    def spacing(self) -> Optional[float]:
        """In millimetres; None before there are a line and a number, and for what cannot be one."""
        if self.marking or self.line is None or not self.scale.mm:
            return None
        return spacing_of(share(*self.line), self.scale.mm, typed_gaps(self.gaps.text()))

    def send(self) -> None:
        mm, photo = self.spacing(), self.scale.photo
        if self.on and mm is not None and photo is not None:
            self.turn_off()
            self._take(mm, photo.page[0])

    # -- what the row says --

    def _hints(self) -> list[str]:
        return [] if not self.scale.sure else [MARK] if self.marking else [COUNT]

    def outcome(self) -> str:
        mm = self.spacing()
        return f"{fixed(mm, 1)} {tr('mm')}" if mm is not None else ""

    def _draw(self) -> None:
        counting, ok = self.on and not self.marking and bool(self.scale.mm), self.spacing() is not None
        self.ok.setEnabled(ok)
        if self.on and self.counting.isHidden() == counting:
            with self._image_keeps_its_size():
                self.counting.setVisible(counting)
        super()._draw()


def spacing_tool(pane: Any, take: Callable[[float, str], Any]) -> Optional[Callable[[], None]]:
    """What opens the tool on a page of the Joins Lab (``joins_page_pane.PagePane``); None while the scale of images is
    switched off."""
    if pane.image_scale is None or not image_scale_enabled():       # what fits in a gap stands on it too
        return None
    tool = MeasureSpacing(pane.image_scale, take, make_room=pane.give_image)
    pane.foot.parentWidget().layout().addWidget(tool.row)
    return tool.turn_on


__all__ = ["COUNT", "MeasureSpacing", "spacing_tool"]
