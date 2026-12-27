# -*- coding: utf-8 -*-
"""What a reader does on the Community tab and in its windows, off the UI thread.

``run`` does the work on a thread and calls back on the UI thread, and never after the widget that asked is
gone. ``write`` is ``run`` for something that is saved (shared/community_store.py): it asks for a sign-in first
where no account is held, and says in the reader's words when nothing was saved.
Tests: tests/test_community_actions_qt.py.
"""
from __future__ import annotations

from typing import Any, Callable, Union

from PyQt6 import sip
from PyQt6.QtCore import QObject
from PyQt6.QtWidgets import QApplication, QMessageBox, QWidget

from desktop.community_refresh import account_of
from desktop.widgets.shelfmark_tree_picker import _Job
from genizah_core import tr

SIGNED_OUT = {'error': 'signed out', 'signed_out': True}


class _Answer(QObject):
    """Takes a job's answer on the UI thread; it goes with the widget that asked, and the answer with it."""

    def __init__(self, asker: QWidget, then: Callable[[Any], None], held: tuple):
        super().__init__(asker)
        self._then, self._held = then, held

    def came(self, _gen: int, answer: object) -> None:
        for widget in self._held:
            if not sip.isdeleted(widget):
                widget.setEnabled(True)
        self.deleteLater()
        self._then(answer)


def run(asker: QWidget, work: Callable[[], Any], then: Callable[[Any], None],
        button: Union[QWidget, tuple, None] = None) -> None:
    """*work* on a thread, then *then(answer)* here (an exception it raised is the answer). *button*, or each
    widget of a tuple, cannot be used meanwhile."""
    held = button if isinstance(button, tuple) else () if button is None else (button,)
    for widget in held:
        widget.setEnabled(False)
    job = _Job(0, work, parent=QApplication.instance())
    job.done.connect(_Answer(asker, then, held).came)
    job.finished.connect(job.deleteLater)
    job.start()


def say(asker: QWidget, text: str) -> None:
    QMessageBox.warning(asker, tr('Community'), text)


def ask(asker: QWidget, question: str, action: str, note: str = '') -> bool:
    """Ask before something that cannot be taken back."""
    box = QMessageBox(QMessageBox.Icon.Question, tr('Community'), question, parent=asker)
    box.setInformativeText(note or tr('This action cannot be undone.'))
    yes = box.addButton(action, QMessageBox.ButtonRole.DestructiveRole)
    box.setDefaultButton(box.addButton(QMessageBox.StandardButton.Cancel))
    box.exec()
    return box.clickedButton() is yes


def signed_in(asker: QWidget, client: Any, text: str) -> bool:
    """Whether an account is held here; when none is, *text* says what one is needed for, over Login."""
    from desktop.corrections_ui import signed_in as offer
    return bool(account_of(client).id) or bool(offer(asker, client, text) and account_of(client).id)


def write(asker: QWidget, client: Any, need: str, work: Callable[[Callable, str], dict], then: Callable[[dict], None],
          button: Union[QWidget, tuple, None] = None, failed: str = '', ended: Callable[[], None] = lambda: None) -> None:
    """Save something: *work(client_of, the account's id)* gives a result of shared/community_store.py, and
    *then(result)* is called once it is saved. *need*: what an account is needed for. *failed*: what is said
    when it was not saved, instead of the usual words. *ended*: called first, saved or not."""
    if not signed_in(asker, client, need):
        return

    def do() -> dict:
        # The sign-in kept here may have ended; the server is asked, on this thread
        account = account_of(client)
        return work(client._get_client, account.id) if account.id and client.is_logged_in() else SIGNED_OUT

    def came(result: Any) -> None:
        ended()
        if isinstance(result, dict) and result.get('success'):
            then(result)
        elif isinstance(result, dict) and result.get('signed_out'):
            say(asker, need)
        elif isinstance(result, dict) and result.get('no_rows'):
            say(asker, tr('Nothing was changed. You may not have permission.'))
        else:
            say(asker, failed or tr('It could not be saved. Try again later.'))
    run(asker, do, came, button)


__all__ = ['ask', 'run', 'say', 'signed_in', 'write']
