# -*- coding: utf-8 -*-
"""Letter-level search chosen for My Library before its index exists: the question.

``GenizahGUI._on_comp_method_changed`` asks it (through ``_maybe_offer_local_passage_build``) when
the gate answers ``passage_local.REASON_LOCAL_NOT_BUILT``: only on an explicit choice of
letter-level search with the scope My Library or Genizah and My Library, never at startup, as a
library build is long and large and the user may never want it. Never for a library with no
folder and no file either: the gate then searches the Genizah alone for Genizah and My Library,
and tells My Library alone that it is empty (``passage_local.passage_scope``,
``passage_local.library_empty``).

* **Build now** runs the My Library build (``run_local_passage_index_build``; its preflight shows
  the figures).
* **Search the Genizah only**, offered with Genizah and My Library: :func:`search_genizah_only`.
* **Ask me later** leaves the search as it was: chunk search, the letter-level choice held back
  (``_comp_method_deferred``) for a build or a load to apply.
"""
from __future__ import annotations

from PyQt6.QtWidgets import QMessageBox

from desktop import passage_lifecycle
from genizah_core import tr

GENIZAH_ONLY = "Search the Genizah only"


def ask(win, scope: str = 'local') -> None:
    """The question, on ``win`` (the main window). ``scope``: the Parallels Search scope it was
    asked for; with ``'all'`` it also offers the Genizah alone."""
    if getattr(win, '_close_pending', False):
        return
    if getattr(win, '_local_passage_build_in_flight', False):
        return
    box = QMessageBox(win)
    box.setWindowTitle(tr("Build letter-level index for My Library?"))
    box.setIcon(QMessageBox.Icon.Question)
    box.setText(tr(
        "Letter-level search in My Library needs its own index, built "
        "from the texts My Library has already extracted. The index does "
        "not update by itself: when My Library changes, you will be told "
        "to rebuild it.\n\n"
        "For a large library this takes up to an hour or more and needs "
        "a lot of free disk space while it runs; you will see the "
        "figures before it starts. You can always build it later from "
        "Settings."))
    btn_build = box.addButton(tr("Build now"), QMessageBox.ButtonRole.AcceptRole)
    btn_genizah = (box.addButton(tr(GENIZAH_ONLY), QMessageBox.ButtonRole.ActionRole)
                   if scope == 'all' else None)
    box.addButton(tr("Ask me later"), QMessageBox.ButtonRole.RejectRole)
    box.setDefaultButton(btn_build)
    box.exec()
    if box.clickedButton() is btn_build:
        win.run_local_passage_index_build()
    elif btn_genizah is not None and box.clickedButton() is btn_genizah:
        search_genizah_only(win)


def search_genizah_only(win) -> None:
    """"Search the Genizah only": Parallels Search's scope to the Genizah, and the letter-level
    search the person just chose, which the question held back (``_comp_method_deferred``).
    Applied now when the Genizah index allows it; while that index is still loading, its load
    applies it (``_honour_deferred_comp_method``); with no Genizah index, its own question is
    asked (``desktop/passage_offer.py``)."""
    combo = getattr(win, 'comp_corpus_scope_combo', None)
    idx = combo.findData('genizah') if combo is not None else -1
    if idx < 0:
        return
    # A person's choice, as if made in the box: `_on_comp_corpus_scope_changed` stores and saves
    # it and re-runs the gate.
    combo.setCurrentIndex(idx)
    win._honour_deferred_comp_method()
    if win._comp_method() == 'passage':
        win._save_session()
        return
    if (win._passage_disabled_reason_now() == passage_lifecycle.REASON_NOT_BUILT
            and not getattr(win, '_passage_load_in_flight', False)):
        win._maybe_offer_passage_build(explicit=True)
