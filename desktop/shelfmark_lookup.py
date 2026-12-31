# -*- coding: utf-8 -*-
"""A typed shelfmark, looked up while the window goes on.

The catalogue has 720,000 forms of shelfmarks. A lookup reads them all, and the first of a session also
builds what it reads (``MetadataManager._get_shelfmark_index`` and, for a shelfmark no record has as it is
typed, the tables of the other forms). On the window's own thread that stopped the program: 19 seconds,
measured with a shelfmark typed as soon as the catalogue was read, while the startup builds ran.

``ask`` looks it up in a thread. The boxes a shelfmark is typed in (Browse's card, the box at the top of the
window, the Reading Desk's, the Joins Lab's) call it first and stop there while it answers True: once the
answer is in, their own function is called again, ``ask`` answers False, and what reads the shelfmark takes
the answer from ``answer``. So opening stays one function, the same whether the answer took long or was
there at once.
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QTimer

from genizah_core import tr

SOON_MS = 150       # an answer that comes this quickly is acted on at once
SAY_MS = 700        # a longer lookup says what it does


def ask(win, box, again, named=None) -> bool:
    """True while what is typed in *box* is being looked up: *again* is called when the answer is in, if the
    same is still typed there and the box in sight. False when the answer is in, or needs no lookup.
    *named*: the shelfmark, when it is not the box's whole text."""
    typed = box.text()
    named = (typed if named is None else named).strip()
    if not named or _held(win, named) is not None:
        return False
    meta = getattr(win, "meta_mgr", None)
    if meta is None or _is_part(meta, named):
        return False
    running = getattr(win, "_shelf_lookup", None)
    if running is not None and running == [box, typed]:
        return True
    from desktop.gui_threads import ShelfmarkResolveThread, _keep_until_finished
    win._shelf_lookup = asked = [box, typed]

    def came(result):
        if sip.isdeleted(box) or getattr(win, "_shelf_lookup", None) is not asked:
            return                                  # the window is gone, or something else was asked since
        win._shelf_lookup = None
        if box.text() == typed and box.isVisible():
            win._shelf_answer = (named, result or {})
            try:
                again()
            finally:
                win._shelf_answer = None

    def say():
        if not sip.isdeleted(box) and getattr(win, "_shelf_lookup", None) is asked:
            bar = getattr(win, "statusBar", None)
            if bar is not None:
                bar().showMessage(tr("Looking for {shelfmark}\u2026").format(shelfmark=f"\u2068{named}\u2069"), 5000)
    # The slots hold what was asked, not the thread: a thread held by its own slot is never let go.
    thread = ShelfmarkResolveThread(meta, named)
    thread.resolved.connect(came)
    thread.failed.connect(lambda _error: came(None))
    thread.start()
    if thread.wait(SOON_MS):
        win._shelf_lookup = None                    # its signal, still on its way, finds nothing asked
        win._shelf_answer = (named, thread.found or {})
        return False
    _keep_until_finished(thread)
    QTimer.singleShot(SAY_MS, say)
    return True


def answer(win, named) -> dict:
    """What ``ask`` found for *named*, given once; looked up here when it was not asked."""
    found = _held(win, named.strip())
    win._shelf_answer = None
    return found if found is not None else win.meta_mgr.resolve_system_by_shelfmark(named) or {}


def _held(win, named):
    held = getattr(win, "_shelf_answer", None)
    return held[1] if held is not None and held[0] == named else None


def _is_part(meta, named) -> bool:
    """An Oxford part's own number opens the part, and names no shelfmark."""
    parse = getattr(meta, "parse_part_identifier", None)
    return parse is not None and bool(parse(named)[1])
