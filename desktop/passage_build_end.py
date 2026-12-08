# -*- coding: utf-8 -*-
"""What the desktop says when a letter-level build ends without a new index.

Kept out of genizah_app.py (tests/test_size_ratchet.py): GenizahGUI's build
handlers, for the Genizah index and for My Library's, call these with the
window as `win`, which is the dialog's parent and owns `status_label`.

A rebuild that fails leaves the previous index in use, and the status line
says so. A FIRST build that fails leaves none, and "the previous index is
still in use" would name an index that never existed, in a line that is easy
to miss after a long build; a dialog says the index could not be built
instead. Which of the two is read from the slot -- is an index in use now? --
not from the status. On a first build `locked`, `invalid_staging`,
`corpus_changed`, `readers_active`, `rename_blocked` and
`reload_failed_first_install` all bring back no index, and so does a rebuild
whose recovery found nothing that opens; a rebuild that ends `readers_active`
or `locked` also brings back none, yet still has its old one installed. A
cancel and a build that raised are worded by the same rule.
"""
from __future__ import annotations

import logging
import os

from PyQt6.QtWidgets import QMessageBox

from desktop import passage_lifecycle, passage_local
from genizah_core import tr

logger = logging.getLogger("genizah." + __name__)


def index_in_use(local: bool = False) -> bool:
    """Is a letter-level index installed in the slot? The same two questions
    the window's gate asks, so a test that answers one answers both."""
    if local:
        return passage_local.local_passage_available()
    return passage_lifecycle.passage_available()


def swap_failed(win, status: str, index, local: bool = False) -> None:
    """A build that ended neither `installed`, `cancelled` nor
    `release_timed_out`. `index`: what it brought back, which the caller has
    already installed."""
    which = 'My Library passage' if local else 'passage'
    if index is None and not index_in_use(local):
        logger.warning('%s build ended as %r with no letter-level index in use', which, status)
        no_index(win, status, local)
        return
    # A rebuild: each of these statuses left the index that was in use in
    # place, the swap protocol's guarantee (`release_timed_out` is the one it
    # does not cover, and the window reloads after it).
    logger.warning('%s build ended as %r', which, status)
    if local:
        win.status_label.setText(tr("The My Library letter-level index could not be replaced. "
                                    "The previous index is still in use."))
    else:
        win.status_label.setText(tr("The letter-level index could not be replaced. The previous "
                                    "index is still in use."))


def cancelled(win, local: bool = False) -> None:
    """A cancel that brought nothing back to install."""
    if index_in_use(local):
        text = (tr("My Library letter-level index build cancelled. Your existing index was "
                   "not changed.") if local
                else tr("Letter-level index build cancelled. Your existing index was not changed."))
    else:
        # A first build has no existing index to speak of.
        text = (tr("My Library letter-level index build cancelled.") if local
                else tr("Letter-level index build cancelled."))
    win.status_label.setText(text)


def raised(win, local: bool = False) -> None:
    """A build that raised, or returned `error`; the caller logged its text."""
    if not index_in_use(local):
        no_index(win, 'error', local)
        return
    QMessageBox.warning(win, tr("Build failed"), tr(
        "The letter-level index could not be built. Details have been written to the log. "
        "Your existing index was not changed."))


def no_index(win, status: str, local: bool = False) -> None:
    """The dialog for a build that left no index in use. `locked` has a known
    cause, so it is named: something else holds the index folder's lock. Only
    one copy of the program runs per data folder (`desktop/single_instance.py`),
    so that is a copy still closing, `scripts/build_passage_index.py` pointed
    at this folder, or this window's own startup check -- hence "window or
    program", not "another window". The others are told to look in the log,
    where the caller wrote the status."""
    if status == 'locked':
        root = passage_local.local_passage_root() if local else passage_lifecycle.passage_root()
        logger.warning('the letter-level index lock %s is held by something else',
                       os.path.join(root, passage_lifecycle.LOCK_NAME))
    if local:
        if status == 'locked':
            text = tr("The My Library letter-level index could not be built: another window or "
                      "program is working on it right now. Details have been written to the log.")
        else:
            text = tr("The My Library letter-level index could not be built. Details have been "
                      "written to the log.")
    elif status == 'locked':
        text = tr("The letter-level index could not be built: another window or program is "
                  "working on it right now. Details have been written to the log.")
    else:
        text = tr("The letter-level index could not be built. Details have been written to "
                  "the log.")
    QMessageBox.warning(win, tr("Build failed"), text)
