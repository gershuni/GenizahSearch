# -*- coding: utf-8 -*-
"""The Manuscript Viewer's way along the shelf: the previous and next shelfmark, and back to the result.

Prev / Next Result go through the results; these arrows, beside the shelfmark, go through the shelf from the
manuscript shown, as Browse's do (the shelf tree: ``shared/shelfmark_tree_view.py::step_from``). The results stay
where they are: the count keeps its number, Next Result goes on from there, and a button beside the count,
"Back to T-S 12.123", opens the result again at its hit. It shows whenever the manuscript on screen is not the
result's, also when paging past a manuscript's last image led out of it.

No arrows for a file of My Library, without the shelf tree, or for a manuscript with no place in it. The read is
Browse's, a few milliseconds, on the UI thread.
"""
from __future__ import annotations

import logging

from PyQt6.QtWidgets import QMessageBox, QPushButton, QWidget

from desktop import edit_mode
from desktop.browse_bars import ARROW_SIDE, flat
from desktop.visual_similarity_button import shelfmark_of
from desktop.widgets import shelfmark_tree_picker as shelf
from desktop.widgets.flow_layout import flow_group
from genizah_core import CURRENT_LANG, tr
from shared.shelfmark_tree_view import placement_request_is_spent, step_from
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

logger = logging.getLogger("genizah." + __name__)


class ShelfSteps:
    """The arrows of one viewer and its way back."""

    def __init__(self, dialog):
        self._dialog = dialog
        self._want = None            # (sys_id, placement id): the place the last step came to
        self._beside = (None, None)  # the shelfmarks the arrows go to
        self.pair = []               # (previous, next)
        self.box = self._arrows()
        self.back = QPushButton()
        self.back.setAutoDefault(False)
        self.back.setVisible(False)
        self.back.clicked.connect(self.to_result)

    def _arrows(self) -> QWidget:
        """The two arrows, Browse's, side by side: they keep their place whatever the shelfmark's length."""
        rtl = CURRENT_LANG == 'he'
        for step in (-1, 1):
            button = flat(QPushButton(), "skip_next" if (step > 0) != rtl else "skip_previous",
                          name=tr("Next shelfmark") if step > 0 else tr("Previous shelfmark"), side=ARROW_SIDE)
            button.setAutoDefault(False)
            button.clicked.connect(lambda _checked=False, by=step: self.step(by))
            self.pair.append(button)
        box = flow_group(*self.pair, spacing=0)
        box.setVisible(False)
        return box

    def stand_in(self, group: QWidget) -> None:
        """The arrows go before the name in *group*: the card's, or the page bar's while the card is hidden."""
        away = self.box.isHidden()
        group.layout().insertWidget(0, self.box)
        self.box.setVisible(not away)

    def sync(self) -> None:
        """The arrows and the way back follow the manuscript shown."""
        dialog = self._dialog
        sid = str(dialog.current_sys_id or '')
        if placement_request_is_spent(self._want, sid):
            self._want = None
        beside = self._read(sid)
        self._beside = beside or (None, None)
        for button, leaf, forward in zip(self.pair, self._beside, (False, True)):
            button.setEnabled(leaf is not None)
            if leaf is None:
                tip = tr("At the end of the shelf") if forward else tr("At the start of the shelf")
            else:
                tip = (tr("Next on the shelf: {shelfmark}") if forward
                       else tr("Previous on the shelf: {shelfmark}")).format(shelfmark=leaf.shelfmark)
            button.setToolTip(tip)
        self.box.setVisible(beside is not None)
        away = self._away()
        if away:
            name = shelf.own_direction(self._result_name(), CURRENT_LANG == 'he')
            self.back.setText(tr("Back to {shelfmark}").format(shelfmark=name))
            self.back.setToolTip(tr("Back to the result you came from"))
        self.back.setVisible(away)

    def step(self, by: int) -> None:
        """The previous (-1) or next (1) shelfmark on the shelf, at its first image; the result's own
        manuscript as its result opens it, at the hit."""
        leaf = self._beside[1 if by > 0 else 0]
        dialog = self._dialog
        if leaf is None or not edit_mode.leave_viewer(dialog):
            return
        self._want = (leaf.sys_id, leaf.id)
        if leaf.sys_id == dialog._rd_result_sid:
            self.to_result()
            return
        dialog.load_page(target=1, sys_id=leaf.sys_id)
        if dialog.current_sys_id != leaf.sys_id:
            QMessageBox.warning(dialog, tr("View Error"), tr("Could not load manuscript data."))
            return
        dialog.src_widget.setVisible(False)          # the result's context, not this manuscript's
        lists = getattr(dialog._app, 'lists_mgr', None)
        if lists:
            lists.add_to_recent(leaf.sys_id, fl_id=dialog._app._normalize_fl_id(dialog.current_fl_id),
                                img=dialog.current_p_num)

    def to_result(self) -> None:
        dialog = self._dialog
        if edit_mode.leave_viewer(dialog):
            dialog.load_result_by_index(dialog.current_result_idx)

    # -- its own

    def _read(self, sid: str):
        service = shelf.shelf_tree_service()
        if service is None or not CORPUS_SYS_ID_RE.fullmatch(sid):
            return None
        try:
            return step_from(service, sid, self._want)
        except Exception as exc:  # noqa: BLE001 -- the shelf is an aid: never stop the viewer
            logger.warning("Shelf step from %s failed: %s", sid, exc)
            return None

    def _away(self) -> bool:
        dialog = self._dialog
        own = getattr(dialog, '_rd_result_sid', None)
        return bool(own and dialog.current_sys_id and own != dialog.current_sys_id)

    def _result_name(self) -> str:
        dialog = self._dialog
        try:
            row = dialog.all_results[dialog.current_result_idx]
        except IndexError:
            row = {}
        return (row.get('display') or {}).get('shelfmark') or shelfmark_of(dialog.meta_mgr, dialog._rd_result_sid)
