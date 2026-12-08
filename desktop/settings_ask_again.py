# -*- coding: utf-8 -*-
"""Settings, General: the questions answered "Do not ask again", asked again (2026-12-08, the owner).

Two startup questions have a "Do not ask again" box, and nothing took the answer back:

* the research data setup at startup (desktop/first_run_data.py, ``DECLINED_KEY`` true), when
  only databases are missing;
* the offer to build or download the letter-level index (desktop/passage_offer.py, ``NEVER_KEY``
  = ``'never'``).

:func:`answered` lists which of them are answered so; :func:`ask_again` clears them, and each is
asked again at its next occasion. Telemetry's "never ask" is not among them: its checkbox in
Settings is the way back, and consent is written only through ``telemetry.set_consent``.
:class:`AskAgainRow` is the row: how many, and "Ask again" (off when none).
"""
from __future__ import annotations

from typing import Callable, List, Optional

from PyQt6.QtWidgets import QHBoxLayout, QLabel, QPushButton

from genizah_core import tr

DATA_SETUP = 'data_setup'
LETTER_LEVEL = 'letter_level'


def _keys():
    """(question, config key, the value meaning "Do not ask again", the value asking again)."""
    from desktop import first_run_data, passage_offer  # noqa: PLC0415 - heavy; only when used
    return ((DATA_SETUP, first_run_data.DECLINED_KEY, True, False),
            (LETTER_LEVEL, passage_offer.NEVER_KEY, 'never', None))


def answered(config: dict) -> List[str]:
    """The questions ``config`` (the app config) says not to ask again."""
    out = []
    for question, key, never, _again in _keys():
        if config.get(key) == never:
            out.append(question)
    return out


def ask_again(save: Callable[[dict], object]) -> None:
    """Clear every "Do not ask again" answer (``save``: the app config's)."""
    save({key: again for _question, key, _never, again in _keys()})


class AskAgainRow:
    """The row: "Questions answered "Do not ask again": N" and "Ask again". ``refresh`` reads the
    config again (Settings calls it each time it opens)."""

    def __init__(self, *, muted: str = "gray", load: Optional[Callable[[], dict]] = None,
                 save: Optional[Callable[[dict], object]] = None):
        if load is None or save is None:
            from genizah_core import load_app_config, save_app_config  # noqa: PLC0415
            load = load or load_app_config
            save = save or save_app_config
        self._load, self._save = load, save
        self.row = QHBoxLayout()
        self.label = QLabel("")
        self.label.setObjectName("ask_again_label")
        self.row.addWidget(self.label)
        self.button = QPushButton(tr("Ask again"))
        self.button.setObjectName("btn_ask_again")
        self.button.setToolTip(tr(
            "The research data setup at startup, and the offer of the letter-level index: "
            "each is asked again the next time."))
        self.button.clicked.connect(self._clicked)
        self.row.addWidget(self.button)
        self.row.addStretch()
        self.refresh()

    def refresh(self):
        try:
            count = len(answered(self._load() or {}))
        except Exception:  # noqa: BLE001 - an unreadable config: nothing to offer
            count = 0
        self.label.setText(tr("Questions answered “Do not ask again”: {count}").format(count=count))
        self.button.setEnabled(count > 0)

    def _clicked(self):
        ask_again(self._save)
        self.refresh()
