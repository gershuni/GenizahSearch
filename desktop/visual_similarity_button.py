# -*- coding: utf-8 -*-
"""The "Visual Similarity (N)" button of Browse and the Manuscript Viewer.

The website's Browse page shows a "Visual Similarity (N)" chip when a manuscript has visual
look-alikes. On the desktop the look-alikes are in the Joins Lab, behind its Visual Similarity
toggle, and nothing on a manuscript's own screen said it had any. This button says so, with the
website's count and the website's words, and opens the Joins Lab with the toggle on.

It is hidden when the look-alike database (the optional ``visual_similarity.db`` download) is
not there, when the manuscript has no look-alikes, and for a file of My Library. Each host calls
``show_for`` wherever the manuscript it shows changes.

**Read on the UI thread, on purpose.** One count is one search of a covering index
(``idx_vs_a``). Measured 2026-12-18 on the real database (1.3 GB, 13.6 million pairs): 0.08 ms
once the file's pages are in memory; on a copy not opened since the machine started, 682
manuscripts each read for the first time took 0.5 ms at the median and 5.4 ms at worst, and the
manuscript with the most look-alikes (5,438) took 0.9 ms. A worker thread would cost more than
the read, and the Joins Lab reads the same service the same way (``_on_anchor_set``).
"""
from __future__ import annotations

import logging

from PyQt6.QtWidgets import QPushButton

from genizah_core import tr

logger = logging.getLogger("genizah." + __name__)

#: The website's look-alike icon (``compare``: its Browse chip and the button on a search result),
#: not the eye: the eye is View on the results' rows. EYE is the emoji the button showed before,
#: for Settings > Icons: Classic.
EYE = "\U0001F441"
ICON = "compare"


def lookalike_count(sys_id) -> int:
    """How many visual look-alikes ``sys_id`` has; 0 without the database or on any error."""
    if not sys_id:
        return 0
    try:
        from shared.visual_similarity_service import get_vs_service
        service = get_vs_service()
        if not service.is_available():
            return 0
        return int(service.get_suggestion_count(sys_id) or 0)
    except Exception as exc:  # noqa: BLE001 -- an aid: never stop a manuscript from loading
        logger.warning("Visual look-alikes of %s not counted: %s", sys_id, exc)
        return 0


def shelfmark_of(meta_mgr, sys_id) -> str:
    """The name the Joins Lab's anchor gets: the catalogue's shelfmark of the manuscript on
    screen, or its system number when the catalogue has none.

    Read from the system number shown, never from the search result a viewer was opened on:
    the viewer's pages run on into the next manuscript while that result stays the first.
    """
    try:
        shelfmark, _title = meta_mgr.get_meta_for_id(sys_id)
    except Exception:  # noqa: BLE001 -- a name for a window: the number will do
        shelfmark = ""
    return shelfmark if shelfmark and shelfmark != "Unknown" else str(sys_id)


def label(count: int) -> str:
    """The website's chip text (``web/pages/browse_enrichment.py``), through the same string."""
    return f'{tr("Visual Similarity")} ({count})'


class VisualSimilarityButton(QPushButton):
    """A plain button, hidden until ``show_for`` finds look-alikes; a click calls ``on_open``."""

    def __init__(self, on_open, parent=None):
        super().__init__(parent)
        from desktop.widgets.icons import set_icon
        set_icon(self, ICON, label=True, emoji=EYE)
        self.count = 0
        self.setVisible(False)
        self.clicked.connect(lambda _checked=False: on_open())

    def show_for(self, sys_id) -> int:
        """Show the count for the manuscript now on screen, or hide. Returns the count."""
        self.count = lookalike_count(sys_id)
        if self.count > 0:
            text = label(self.count)
            self.setText(text)
            self.setToolTip(text)
            self.setAccessibleName(text)
        self.setVisible(self.count > 0)
        return self.count
