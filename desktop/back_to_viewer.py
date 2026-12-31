# -*- coding: utf-8 -*-
"""The way from Browse back to the Manuscript Viewer it was opened from.

"Open in Browse" closes the viewer (``ResultDialog.open_full_transcription``). A button at the start of Browse's
first line opens it again, on the same list, result and page. It is there while the reader goes on from that result
in Browse, to other pages and other manuscripts, and gone once Browse is opened from somewhere else, another viewer
is opened, or a new search replaces the results (``forget``).
"""
from __future__ import annotations

from typing import Any

from PyQt6 import sip
from PyQt6.QtWidgets import QPushButton

from desktop import theme
from desktop.widgets.icons import set_icon
from genizah_core import tr


class BackToViewer:
    """The button, and what opens the viewer again: its list, and where in it the reader was."""

    def __init__(self, win: Any):
        self._win, self._left = win, None  # type: Any, Optional[dict]
        self.button = QPushButton(tr("Back to the viewer"))
        set_icon(self.button, "visibility")                  # the eye that opened it, in the results' rows
        self.button.setToolTip(tr("Open the Manuscript Viewer again, at the result you came from"))
        theme.set_role(self.button, theme.FLAT_ROLE)
        self.button.clicked.connect(lambda _checked=False: self.go())
        self.button.setVisible(False)

    def came_from(self, dialog: Any) -> None:
        """Browse was opened from *dialog*, a viewer that is about to close."""
        through = dialog.through
        self._left = {
            "results": dialog.all_results, "index": dialog.current_result_idx,
            "summary": getattr(dialog, "_results_filter_summary", None),
            "through": through.again() if through is not None else None,
            "page": (dialog.current_sys_id, dialog.current_volume_ie, dialog.current_p_num)}
        self.button.setVisible(True)

    def forget(self) -> None:
        self._left = None
        self.button.setVisible(False)

    def go(self) -> None:
        left, win = self._left, self._win
        if left is None:
            return
        open_now = getattr(win, "_result_dialog", None)
        if open_now is not None and not sip.isdeleted(open_now) and open_now.isVisible():
            open_now.raise_()                                # it stayed open: an edit in it was not to be left
            open_now.activateWindow()
            return
        dialog = win._show_result_dialog(left["results"], left["index"], filter_summary=left["summary"],
                                         through=left["through"])
        sid, volume, page = left["page"]
        if dialog is not None and page is not None and (dialog.current_sys_id, dialog.current_volume_ie) == (sid, volume) \
                and dialog.current_p_num != page:
            dialog.load_page(target=page)


def forget(win: Any) -> None:
    """Browse is not, or no longer, open from a viewer."""
    way = getattr(win, "browse_back", None)
    if way is not None:
        way.forget()
