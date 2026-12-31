# -*- coding: utf-8 -*-
"""The What's New window: what is new since a version, which Earlier and Later move one step, each thing with a button that
shows it in its place, then every change in words.

It only asks: "Show me" and "Take the tour" close it and leave what was chosen in ``chosen``, and
``desktop/whats_new_tour.py`` goes there once the window is gone.
"""
from __future__ import annotations

import html
import re
from typing import Sequence

from PyQt6.QtCore import QEvent, Qt
from PyQt6.QtWidgets import (
    QApplication, QDialog, QFrame, QGridLayout, QHBoxLayout, QLabel, QPushButton, QScrollArea,
    QSizePolicy, QVBoxLayout, QWidget,
)

import genizah_core
from desktop import theme
from desktop.browse_bars import Panel, QuietLabel, _tinted
from desktop.version_history import FRAME_ALLOWANCE, PREFERRED_SIZE, fit_size, render_html
from desktop.whats_new_tour import apart
from desktop.widgets.flow_layout import FlowWidget, flow_group
from desktop.widgets.icons import IconLabel
from genizah_core import tr
from shared import whats_new_gains
from shared.whats_new_history import releases, version_key
from shared.whats_new_tour import (
    AREAS, Look, Stop, area_label, by_area, in_language, long_date, main_first, marked, newer_than, steps, tour,
)

#: Points over the program's text: the window's title, a part's heading, an area's.
TITLE, PART, AREA = 5, 3, 1
GAP = 8


def _words(text: str, *, over: float = 0, bold: bool = False) -> QLabel:
    """A line of plain text that wraps, *over* points over the program's."""
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.PlainText)
    label.setWordWrap(True)
    if bold:
        font = label.font()
        font.setBold(True)
        label.setFont(font)
    if over:
        theme.follow_text_size(label, over)
    return label


def _whole(text: str) -> str:
    """*text* with the names of the automatic texts in their own direction, never broken at the hyphen."""
    return re.sub(r'MiDRASH-(v0\.8|Dicta)', lambda name: apart(f'MiDRASH-\u2060{name[1]}'), text)


def _rich(text: str) -> QLabel:
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.RichText)
    label.setWordWrap(True)
    return label


class _SmallPrint(QLabel):
    """Muted like ``QuietLabel``, but whole: it wraps."""

    def __init__(self, text: str):
        super().__init__(text)
        self.setTextFormat(Qt.TextFormat.PlainText)
        self.setWordWrap(True)
        _tinted(self)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange:
            _tinted(self)


class WhatsNewWindow(QDialog):
    """*stops*: the ones this copy can show. *since*: the version it counts from at first, one of
    the desktop's releases."""

    def __init__(self, parent, stops: Sequence[Stop], since: str):
        super().__init__(parent)
        #: What "Show me" or "Take the tour" asked for: the stops, and the one shown first, None for a tour.
        self.chosen: list[Stop] = []
        self.first: Stop | None = None
        #: The example of ``first`` that was pressed, None for its own place.
        self.look: Look | None = None
        self._stops = list(stops)
        self._lang = genizah_core.CURRENT_LANG
        self.setWindowTitle(tr("What's new"))
        self.setModal(True)
        self.setWindowFlags(self.windowFlags() & ~Qt.WindowType.WindowContextHelpButtonHint)
        if self._lang == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        screen = (parent.screen() if parent is not None else None) or QApplication.primaryScreen()
        minimum, size = fit_size(screen.availableGeometry().size() if screen is not None
                                 else PREFERRED_SIZE + FRAME_ALLOWANCE)
        self.setMinimumSize(minimum)
        self.resize(size)

        self._days = {release['version']: release['date'] for release in releases('desktop')}
        self._own = self._since = since if since in self._days else next(iter(self._days))
        self.lbl_since = QLabel()
        self.btn_earlier, self.btn_later = QPushButton(tr("Earlier")), QPushButton(tr("Later"))
        for which, button in enumerate((self.btn_earlier, self.btn_later)):
            button.setAutoDefault(False)
            button.clicked.connect(lambda _checked=False, which=which: self.show_since(self._around[which]))
        self.btn_tour = QPushButton()
        theme.set_role(self.btn_tour, theme.PRIMARY_ROLE)
        self.btn_tour.clicked.connect(self._take_the_tour)
        self.title = _words(tr("What's new"), over=TITLE, bold=True)
        chooser = FlowWidget(margin=0, h_spacing=2 * GAP, v_spacing=GAP // 2)
        chooser.add_widget(flow_group(self.btn_earlier, self.lbl_since, self.btn_later))
        chooser.add_widget(self.btn_tour)

        self._area = QScrollArea()
        self._area.setFrameShape(QFrame.Shape.NoFrame)
        self._area.setWidgetResizable(True)
        self._area.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        close = QPushButton(tr("Close"))
        theme.set_role(close, theme.QUIET_ROLE)
        close.setAutoDefault(False)
        close.clicked.connect(self.reject)
        foot = QHBoxLayout()
        foot.addStretch()
        foot.addWidget(close)

        column = QVBoxLayout(self)
        column.addWidget(Panel(self.title, chooser, card=True))
        column.addWidget(self._area, 1)
        column.addLayout(foot)
        self._fill()
        self.btn_earlier.setFocus()

    def since(self) -> str:
        """The version the window counts from now."""
        return self._since

    def show_since(self, version: str) -> None:
        self._since = version
        self._fill()

    # -- what it shows --------------------------------------------------------------------------
    def _fill(self) -> None:
        """Everything under the card, for the version chosen."""
        since = self.since()
        self.lbl_since.setText(f'{tr("Since version")} {apart(since)} \u00b7 {apart(long_date(self._days[since], self._lang))}')
        self._around = steps(self._stops, list(self._days), since, self._own)
        for version, button in zip(self._around, (self.btn_earlier, self.btn_later)):
            button.setEnabled(bool(version))
            button.setToolTip(f'{tr("Since version")} {apart(version)}' if version else '')
        found = newer_than(self._stops, since)
        count = len(tour(found))
        self.btn_tour.setText(tr("Take the tour ({n} stops)").format(n=count) if count > 1
                              else tr("Take the tour"))
        self.btn_tour.setVisible(count > 0)

        page = QWidget()
        self._page = column = QVBoxLayout(page)
        beside_bar = (GAP, 0) if self.isRightToLeft() else (0, GAP)     # Qt does not mirror margins
        column.setContentsMargins(beside_bar[0], 0, beside_bar[1], 0)
        column.setSpacing(GAP)
        self._found = found
        if found:
            column.addWidget(_words(tr("Things to see"), over=PART, bold=True))
        else:
            column.addWidget(_words(
                tr("Nothing new to see since version {version}.").format(version=apart(since))))
            self._found = found = newer_than(self._stops, self._around[0]) if self._around[0] else []
            if found:
                column.addWidget(_words(tr("The latest changes"), over=PART, bold=True))
        mains, others = main_first(found)
        for stop in mains:
            column.addWidget(self._main_card(stop))
        for area, inside in by_area(others):
            heading = IconLabel(f"tool:{AREAS[area].icon}", tr(area_label(area, 'desktop')))
            font = heading.font()
            font.setBold(True)
            heading.setFont(font)
            theme.follow_text_size(heading, AREA)
            column.addWidget(heading)
            for stop in inside:
                column.addWidget(self._card(stop))
        every = releases('desktop')
        low = version_key(since)
        self._changes = [(label, body) for label, body in (
            (tr("Every change"), [r for r in every if version_key(r['version']) > low]),
            (tr("Earlier versions"), [r for r in every if version_key(r['version']) <= low])) if body]
        self._texts = []
        for label, _body in self._changes:
            column.addWidget(_words(label, over=PART, bold=True))
            text = QLabel()
            text.setTextFormat(Qt.TextFormat.RichText)
            text.setWordWrap(True)
            text.setAlignment(Qt.AlignmentFlag.AlignTop | Qt.AlignmentFlag.AlignLeading)
            text.setSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Minimum)
            text.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
            self._texts.append(text)
            column.addWidget(text)
        self._write_changes()
        column.addStretch()
        self._area.setWidget(page)              # the page before it is deleted

    def _write_changes(self) -> None:
        """The changes in words, in the colours of the window's scheme now."""
        for text, (_label, body) in zip(self._texts, self._changes):
            text.setText(render_html(body, self._lang))

    def _card(self, stop: Stop) -> QWidget:
        title = in_language(stop.title, self._lang)
        said = QVBoxLayout()
        said.setSpacing(2)
        said.addWidget(_words(title, bold=True))
        said.addWidget(_words(in_language(stop.text, self._lang)))
        if stop.was:
            said.addWidget(_SmallPrint(tr("Before: {place}").format(place=in_language(stop.was, self._lang))))
        show = self._show_me(stop)
        inside = QWidget()
        row = QHBoxLayout(inside)
        row.setContentsMargins(0, 2, 0, 2)
        row.setSpacing(2 * GAP)
        row.addLayout(said, 1)
        row.addWidget(show, 0, Qt.AlignmentFlag.AlignVCenter)
        return Panel(inside)

    def _show_me(self, stop: Stop) -> QPushButton:
        show = QPushButton(tr("Show me"))
        theme.set_role(show, theme.QUIET_ROLE)
        show.setAutoDefault(False)
        show.setAccessibleName(tr("Show me: {title}").format(title=apart(in_language(stop.title, self._lang))))
        show.clicked.connect(lambda _checked=False: self._leave(self._found, stop))
        return show

    def _main_card(self, stop: Stop) -> QWidget:
        """A release's main item: what was gained in figures, and one line before and after."""
        def say(pair) -> str:
            return _whole(in_language(pair, self._lang))

        main, inside = stop.main, QWidget()
        column = QVBoxLayout(inside)
        column.setContentsMargins(GAP, GAP, GAP, GAP)
        column.setSpacing(GAP)
        column.addWidget(_words(say(stop.title), over=PART, bold=True))
        column.addWidget(_words(f'{say(stop.text)} {say(main.more)}'))
        for figure, what in main.figures:
            column.addWidget(_rich(f'<b style="font-size: large">{html.escape(say(figure))}</b> {html.escape(say(what))}'))
        column.addWidget(_words(say(main.example), bold=True))
        lines = QGridLayout()
        lines.setHorizontalSpacing(2 * GAP)
        lines.setVerticalSpacing(2)
        lines.setColumnStretch(1, 1)
        beside = 'right' if self._lang == 'he' else 'left'      # next to its name in either language
        for row, (name, line) in enumerate(main.lines):
            text = _rich(f'<div dir="rtl" align="{beside}">' + ''.join(
                f'<b><u>{html.escape(piece)}</u></b>' if differs else html.escape(piece)
                for piece, differs in marked(line)) + '</div>')
            theme.follow_text_size(text, AREA)
            lines.addWidget(QuietLabel(_whole(name)), row, 0)
            lines.addWidget(text, row, 1)
        column.addLayout(lines)
        column.addWidget(_words(say(main.meaning)))
        self._add_gains(column, stop)
        for heading, text in main.notes:
            column.addWidget(_SmallPrint(f'{say(heading)}. {say(text)}'))
        column.addWidget(self._show_me(stop), 0, Qt.AlignmentFlag.AlignLeading)
        return Panel(inside, card=True)

    def _add_gains(self, column: QVBoxLayout, stop: Stop) -> None:
        """Everything that was improved in the texts: each with its number in this copy's data, and its examples,
        which open in the tour."""
        def say(pair) -> str:
            return _whole(in_language(pair, self._lang))

        gains = whats_new_gains.shown(stop.main)
        if gains:
            column.addWidget(_words(say(stop.main.gained), over=AREA, bold=True))
        for one in gains:
            column.addWidget(_rich(f'<b>{html.escape(_whole(one.title(self._lang)))}.</b> '
                                   f'{html.escape(say(one.gain.text))}'))
            links = [(apart(in_language(look.label, self._lang)), stop, look) for look in one.looks]
            links += [(tr("Show me"), other, None) for other in self._found if other.key == one.gain.stop]
            if links:
                row = FlowWidget(margin=0, h_spacing=GAP, v_spacing=GAP // 2)
                for label, there, look in links:
                    row.add_widget(self._link(label, there, look))
                column.addWidget(row)

    def _link(self, label: str, stop: Stop, look: Look | None) -> QPushButton:
        button = QPushButton(label)
        theme.set_role(button, theme.QUIET_ROLE)
        button.setAutoDefault(False)
        button.setAccessibleName(tr("Show me: {title}").format(title=label if look else apart(in_language(stop.title, self._lang))))
        button.clicked.connect(lambda _checked=False: self._leave(self._found, stop, look))
        return button

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange and hasattr(self, '_texts'):
            self._write_changes()

    # -- what it is asked -----------------------------------------------------------------------
    def _take_the_tour(self) -> None:
        self._leave(self._found)

    def _leave(self, stops: list[Stop], first: Stop | None = None, look: Look | None = None) -> None:
        self.chosen, self.first, self.look = stops, first, look
        self.accept()
