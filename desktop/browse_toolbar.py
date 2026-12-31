# -*- coding: utf-8 -*-
"""The lists and the record's line of Browse's bars (``desktop/browse_bars.py``), at every text size
(Settings > Text size, design review D5).

The page list, the volume list and the small note under the record's name follow the program's text
size: they kept 100 px, 170 px and 11 px. The record's line wraps at its words: a catalogue title of
100 letters is some 1,460 px at the largest size, wider than the window (``record_line``).

The two lists are as wide as their rows, not their old widths grown with the text, so the page bar
keeps to one line where it can. The volume list, where there is less room, shows the volume's name
without its page count, the whole row in its tooltip (``VolumeList``). The "Version" chooser shortens
its row too (``VersionList``).
"""
from __future__ import annotations

import re

from PyQt6.QtCore import QEvent, QSize, Qt
from PyQt6.QtGui import QFontMetricsF
from PyQt6.QtWidgets import QComboBox, QLabel, QStyle, QStyleOptionComboBox, QStylePainter

from desktop import theme
from desktop.widgets import on_font_change
from desktop.widgets.flow_layout import FlowText
from genizah_core import tr

#: The page list's width where its rows take less, in pixels.
PAGE_WIDTH = 72
#: The volume list's width where its rows take less, in pixels: its width before the text size.
VOLUME_WIDTH = 170
#: The note under the record's name (an Oxford part's title): 11 px beside 9 pt text.
NOTE_OFFSET = -0.75
#: The "Version" chooser's most and least width, in average letters: 240 and 132 px at 9 pt, the
#: Manuscript Viewer's. The least holds "MiDRASH-Dicta" whole, in Windows' own styles too.
VERSION_ROOM, VERSION_LEAST = 40, 22
_ELLIPSIS = "\u2026"
#: The item data role that holds a volume's name ("כרך 1"), its row without its page count.
NAME_ROLE = Qt.ItemDataRole.UserRole + 1


def page_list() -> QComboBox:
    """Browse's page list: its text the program's size, as wide as its longest row (``fit_page_list``,
    again when it is filled) at every level."""
    combo = QComboBox()
    combo.setEditable(False)
    theme.follow_text_size(combo, 0)
    fit_page_list(combo)
    on_font_change(combo, lambda: fit_page_list(combo))
    return combo


def fit_page_list(combo) -> None:
    """*combo* as wide as its longest row, and ``PAGE_WIDTH`` px where that is less."""
    combo.setFixedWidth(max(PAGE_WIDTH, theme.label_room(combo)[0]))


def fill_pages(win, total: int, at: int) -> None:
    """The bar's page list, its "Folio" and its count, for the manuscript Browse shows: *total* pages, on the
    *at*-th. The rows are the folios' names (the catalogue's images) only where there are as many of them as the
    search index has pages: else a name would stand by another page."""
    folios = win._browse_folio_images
    if not folios or len(folios) != total:
        folios = []
    combo = win.combo_browse_page
    combo.blockSignals(True)
    combo.clear()                       # always again: the next manuscript can have as many pages
    combo.addItems([f.get('folio_label', str(i)) or '' for i, f in enumerate(folios, 1)]
                   or [str(i) for i in range(1, total + 1)])
    fit_page_list(combo)
    if 0 < at <= total:
        combo.setCurrentIndex(at - 1)
    combo.blockSignals(False)
    named = bool(folios and 0 < at <= len(folios) and folios[at - 1].get('folio_label', ''))
    if named:
        win.lbl_browse_folio.setText(tr('Folio'))        # its name is the list's row
    win.lbl_browse_folio.setVisible(named)
    if total > 0:
        win.lbl_browse_page_count.setText(f"{tr('of')} {total} {tr('pages')}")
    win.lbl_browse_page_count.setVisible(total > 0)


def pages_changed(win) -> None:
    """Pages came or went (shared/new_pages.py) while Browse shows a manuscript: the bar's list, and where the page
    on show stands in it. The page itself stays as it is."""
    sys_id, number = win.current_browse_sid, win.current_browse_p
    if not sys_id or number is None or win.btn_b_all.isChecked() or win._is_browsing_local():
        return
    page = win.searcher.get_browse_page(sys_id, p_num=number, absolute_index=win.current_browse_internal_idx,
                                        volume_ie=win.current_browse_volume_ie)
    if not page or page.get('metadata_only'):
        return
    if page['p_num'] != number:                         # the page on show went: from here on by its number
        win.current_browse_internal_idx = None
        return
    win.current_browse_internal_idx = page['internal_index']
    win.browse_info.page(sys_id, number, page['total_pages'])
    fill_pages(win, page['total_pages'], page['current_idx'])


class VolumeList(QComboBox):
    """Browse's volume list: as wide as its longest row (never less than ``VOLUME_WIDTH`` px) where its
    row has room; where it has not, the volume's name without its page count ("כרך 1"), the whole row
    in its tooltip, and the name shortened with an ellipsis only in less room than a layout gives it.
    Its least width is its longest name and its arrow: the volume always shows, and the list never
    makes the row wider than the text pane. ``currentText()`` stays whole; ``shown_text()`` is the
    row as painted."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setEditable(False)
        self.setSizeAdjustPolicy(QComboBox.SizeAdjustPolicy.AdjustToContents)
        self._shown = ""
        self.currentIndexChanged.connect(lambda _index: self._fit())

    def shown_text(self) -> str:
        self._fit()                     # a list filled with its signals off says nothing of its new row
        return self._shown

    def add_volume(self, name: str, detail: str, data) -> None:
        """A row "*name* (*detail*)" for the volume *data* (its IE id)."""
        self.addItem(f"{name} ({detail})", data)
        self.setItemData(self.count() - 1, name, NAME_ROLE)

    def _name(self, index: int) -> str:
        return self.itemData(index, NAME_ROLE) or self.itemText(index)

    def _option(self) -> QStyleOptionComboBox:
        option = QStyleOptionComboBox()
        self.initStyleOption(option)
        return option

    def sizeHint(self):  # noqa: N802 - Qt API
        hint = super().sizeHint()
        hint.setWidth(max(hint.width(), VOLUME_WIDTH))
        return hint

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        hint = super().minimumSizeHint()
        metrics = QFontMetricsF(self.font(), self)
        room = max([metrics.horizontalAdvance(self._name(i)) for i in range(self.count())]
                   + [metrics.horizontalAdvance(_ELLIPSIS)])
        least = self.style().sizeFromContents(QStyle.ContentsType.CT_ComboBox, self._option(),
                                              QSize(int(room) + 3, hint.height()), self)
        hint.setWidth(min(hint.width(), least.width()))
        return hint

    def resizeEvent(self, event):  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._fit()

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)        # a hidden widget's resizes are held back until it is shown
        self._fit()

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)      # a new font or style changes what fits; no resize says so
        if event.type() in (QEvent.Type.FontChange, QEvent.Type.StyleChange):
            self._fit()

    def _fit(self):
        text, option = self.currentText(), self._option()
        field = self.style().subControlRect(QStyle.ComplexControl.CC_ComboBox, option,
                                            QStyle.SubControl.SC_ComboBoxEditField, self)
        room = field.width() - 2        # the label is drawn a pixel in from each side of its field
        if not option.currentIcon.isNull():                     # a correction's status, before its text
            room -= option.iconSize.width() + 4
        metrics = self.fontMetrics()
        shown = text
        if metrics.horizontalAdvance(text) > room:
            name = self._name(self.currentIndex()) if self.currentIndex() >= 0 else text
            shown = name if metrics.horizontalAdvance(name) <= room else metrics.elidedText(
                name, Qt.TextElideMode.ElideRight, max(0, room))
        if shown != self._shown:
            self._shown = shown
            self.update()
        self.setToolTip(text if shown != text else "")

    def paintEvent(self, event):  # noqa: N802 - Qt API
        painter = QStylePainter(self)   # QComboBox.paintEvent's own steps, with the row fitted
        option = self._option()
        painter.drawComplexControl(QStyle.ComplexControl.CC_ComboBox, option)
        option.currentText = self.shown_text()
        painter.drawControl(QStyle.ControlElement.CE_ComboBoxLabel, option)


class VersionList(VolumeList):
    """Browse's "Version" chooser. An edition's row is its whole reference ("Moshe Gil, In the Kingdom
    of Ishmael (in Hebrew) (1997), vol. 2."), and the chooser as wide as that pushed Edit and the
    buttons after it out of sight. It takes up to ``VERSION_ROOM`` average letters and gives way to
    ``VERSION_LEAST`` before they do; a row that does not fit is shortened, whole in the tooltip and
    in the opened list. While All pages is open it is held: whatever arrives for the page (its
    versions, its corrections) turns it on only once the view is left."""

    _offered, _held = True, False

    def setEnabled(self, on):  # noqa: N802 - Qt API
        self._offered = bool(on)
        super().setEnabled(self._offered and not self._held)

    def hold(self, held: bool):
        self._held = held
        self.setEnabled(self._offered)

    def _within(self, letters: int) -> QSize:
        hint = QComboBox.sizeHint(self)
        # 4: _fit keeps a pixel free on each side of the field, which a style's own hint does not count
        hint.setWidth(min(hint.width() + 4, letters * self.fontMetrics().averageCharWidth()))
        return hint

    def sizeHint(self):  # noqa: N802 - Qt API
        return self._within(VERSION_ROOM)

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return self._within(VERSION_LEAST)


def show_volumes(gui, volumes) -> None:
    """Fill Browse's volume list with *volumes* and show it, for a record with two or more (and not
    in View All, which shows every page at once); hide it otherwise. Each row is "כרך N (P pages)", as
    many as the page list has, the current volume chosen."""
    combo = gui.combo_browse_volume
    if len(volumes) > 1 and not gui.btn_b_all.isChecked():
        combo.blockSignals(True)
        combo.clear()
        here = gui.searcher.volume_page_counts(getattr(gui, 'current_browse_sid', None))
        for v in volumes:
            pages = here.get(v['ie_id']) or v.get('transcription_pages') or v['page_count']
            combo.add_volume(f"\u05DB\u05E8\u05DA {v['suffix']}", f"{pages} {tr('pages')}", v['ie_id'])
        active_ie = getattr(gui, 'current_browse_volume_ie', None)
        for i, v in enumerate(volumes):
            if v['ie_id'] == active_ie:
                combo.setCurrentIndex(i)
                break
        combo.blockSignals(False)
        combo.setVisible(True)
        combo._fit()                    # signals were held while it was filled
    else:
        combo.setVisible(False)


def note_span(text: str) -> str:
    """*text* as the line's small note, in rich text, 0.75 pt under the program's text size
    (``NOTE_OFFSET``) at the level the line is drawn at: Qt's rich text takes no size relative to
    the line's (92%, 0.92em), and a size in pixels kept 11 px at every level. A level chosen while
    a record is shown redraws its note at the new size (``record_line``)."""
    return f"{_note_head()}{text}</span>"


def _note_head() -> str:
    return f"<span style='font-size: {theme.text_pt(NOTE_OFFSET):g}pt;'>"


_NOTE_HEAD = re.compile(r"<span style='font-size: [\d.]+pt;'>")


def record_line(text: str) -> QLabel:
    """What the card says of the record under its name: its title and an Oxford part's note
    (``note_span``), at the program's text size. It wraps at its words, so a long title never makes
    the tab wider than the window, and the whole of it can be read; and at each change of the text
    size its note is drawn again at the new level's size."""
    line = FlowText(text)
    theme.follow_text_size(line, 0)
    line.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
    on_font_change(line, lambda: line.setText(_NOTE_HEAD.sub(_note_head(), line.text())))
    return line
