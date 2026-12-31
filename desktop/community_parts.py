# -*- coding: utf-8 -*-
"""The pieces the Community tab and its windows are drawn from: labels, what a reader wrote with its links,
the words a correction changed, a manuscript's picture with its arrows, and the choices of a window.

Everything a reader wrote is escaped here. Colours come from the window's own scheme (``desktop.theme``), and
no widget has a stylesheet of its own. Tests: tests/test_community_tab_qt.py.
"""
from __future__ import annotations

import re
from dataclasses import replace
from html import escape
from typing import Any, Callable, Iterable, Optional

from PyQt6.QtCore import QEvent, QRect, QRectF, QSize, Qt, QUrl
from PyQt6.QtGui import QColor, QDesktopServices, QFont, QFontMetrics, QPainter, QPalette, QPen, QPixmap
from PyQt6.QtWidgets import (
    QAbstractButton, QApplication, QButtonGroup, QFrame, QHBoxLayout, QLabel, QPushButton, QScrollArea, QSizePolicy,
    QVBoxLayout, QWidget)

import genizah_core
from desktop import theme
from desktop.browse_bars import Group, QuietLabel, flat, line
from desktop.community_pictures import PANE, Pictures
from desktop.widgets import text_lines_to_html
from desktop.widgets.icons import icon
from genizah_core import tr
from shared import community_words as words
from shared.browse_map_utils import _strip_library_prefix
from shared.community import FINDING, IDENTIFICATION, QUESTION, Author, Place, linked_place
from shared.text_changes import IN, OUT, SAME

#: What an item is, for its icon: a post's kind, or one of these.
CORRECTION, JOIN, NOTE, PUZZLE = 'correction', 'join', 'note', 'puzzle'
ICONS = {QUESTION: 'help_outline', IDENTIFICATION: 'sell', FINDING: 'lightbulb', CORRECTION: 'edit_note',
         JOIN: 'tool:joins', NOTE: 'comment', PUZZLE: 'tool:puzzle', words.COMMENT: 'comment'}
_POST_PATH = re.compile(r'^/discoveries/(\d+)$')
LTR, RTL, END = '\u2066', '\u2067', '\u2069'


def lang() -> str:
    return 'he' if genizah_core.CURRENT_LANG == 'he' else 'en'


def dark() -> bool:
    return theme.is_dark(QApplication.palette())


def tones() -> theme.Shades:
    return theme.shades(dark())


def leading() -> Qt.AlignmentFlag:
    """The window's own leading side, whatever the direction of the text."""
    side = Qt.AlignmentFlag.AlignRight if QApplication.isRightToLeft() else Qt.AlignmentFlag.AlignLeft
    return Qt.AlignmentFlag.AlignAbsolute | side


def isolated(text: str) -> str:
    """*text* in its own direction inside any other."""
    return f'{RTL if words.direction(text) == "rtl" else LTR}{text}{END}'


def shelfmark_of(window: Any, place: Place) -> str:
    """How a manuscript is called here: the catalogue's shelfmark, without the library's name before it."""
    name = place.shelfmark
    manager = getattr(window, 'meta_mgr', None)
    if not name and place.sys_id and manager is not None:
        try:
            found = manager.get_meta_for_id(place.sys_id)[0] or ''
        except Exception:
            found = ''
        name = '' if found == 'Unknown' else found
    name = re.sub(r'^Cambridge University Library Ms\. ', '', name)
    return _strip_library_prefix(name) or place.sys_id


def author_name(author: Author, anonymous: bool = False) -> str:
    """Whose an item is. "Anonymous" is only for who asked for it: a name that could not be read is left out.
    In its own direction: beside a name in the other script a date is drawn in two parts, its day before the name."""
    return tr('Anonymous') if anonymous else isolated(author.name) if author.name else ''


def byline(*parts: str) -> str:
    return ' · '.join(part for part in parts if part)


# --- labels ----------------------------------------------------------------------------------------

def at_start(label: QLabel) -> QLabel:
    """*label* at the side its window reads from: by itself it goes by its text, and a shelfmark is never Hebrew."""
    label.setAlignment(leading() | Qt.AlignmentFlag.AlignVCenter)
    return label


def bold(text: str, offset: float = 0.0) -> QLabel:
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.PlainText)
    font = label.font()
    font.setBold(True)
    label.setFont(font)
    if offset:
        theme.follow_text_size(label, offset)
    return label


class Title(QLabel):
    """What an item is called, in the direction of its own language, at the window's leading side: as many
    lines as its width needs. (A wrapped QLabel asks for the lines of a width it guesses.)"""

    def __init__(self, text: str, offset: float = 4.0):
        super().__init__(isolated(text))
        self.setTextFormat(Qt.TextFormat.PlainText)
        font = self.font()
        font.setBold(True)
        self.setFont(font)
        theme.follow_text_size(self, offset)
        self.setWordWrap(True)
        self.setAlignment(leading() | Qt.AlignmentFlag.AlignTop)
        self.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)

    def minimumSizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return QSize(80, self.fontMetrics().height())

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return QSize(super().sizeHint().width(), self.fontMetrics().height())


class KindLabel(QLabel):
    """What an item is, in the program's green."""

    def __init__(self, text: str):
        super().__init__(text)
        self.setTextFormat(Qt.TextFormat.PlainText)
        font = self.font()
        font.setBold(True)
        self.setFont(font)
        self._tint()

    def _tint(self) -> None:
        palette, tone = self.palette(), QColor(link_colour())
        if palette.color(QPalette.ColorRole.WindowText) != tone:
            palette.setColor(QPalette.ColorRole.WindowText, tone)
            self.setPalette(palette)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.ApplicationPaletteChange:
            self._tint()


def link_colour() -> str:
    return '#34d399' if dark() else theme.PRIMARY


class Words(QLabel):
    """Something to read: rich text of a given direction, selectable, its links handed to *on_link*. It is
    drawn again (*draw*) when the window turns dark or light, since its colours are in the text."""

    def __init__(self, draw: Callable[[], str], right_to_left: bool, offset: float = 0.5, space: float = 1.15,
                 on_link: Optional[Callable[[str], None]] = None):
        super().__init__()
        self._draw, self._rtl, self._space = draw, right_to_left, space
        self.setWordWrap(True)
        self.setTextFormat(Qt.TextFormat.RichText)
        self.setLayoutDirection(Qt.LayoutDirection.RightToLeft if right_to_left else Qt.LayoutDirection.LeftToRight)
        self.setAlignment(Qt.AlignmentFlag.AlignTop | Qt.AlignmentFlag.AlignLeading)
        self.setTextInteractionFlags(Qt.TextInteractionFlag.TextBrowserInteraction)
        theme.follow_text_size(self, offset)
        if on_link:
            self.linkActivated.connect(on_link)
        self.redraw()

    def redraw(self) -> None:
        self.setText(f'<style>a{{color:{link_colour()};text-decoration:none}}</style>'
                     f'<div dir="{"rtl" if self._rtl else "ltr"}" style="line-height:{round(self._space * 100)}%">'
                     f'{self._draw()}</div>')

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.ApplicationPaletteChange:
            self.redraw()


# --- what a reader wrote ---------------------------------------------------------------------------

def text_html(window: Any, text: str) -> str:
    """What a reader wrote: each paragraph in its own direction, an address of a manuscript as its shelfmark."""
    def said(piece: str, url: str, place: Optional[Place]) -> str:
        if place is not None:
            image = f', {words.image_name(place, tr)}' if place.page else ''
            name = f'{shelfmark_of(window, place)}{image}'
            return f'<a href="{escape(url or place.browse_url)}">{LTR}{escape(name)}{END}</a>'
        return f'<a href="{escape(url)}">{LTR}{escape(piece)}{END}</a>' if url else escape(piece)

    return ''.join(
        f'<p dir="{words.direction(part)}" style="margin-top:{0 if first else 8}px;margin-bottom:0px">'
        f'{"<br>".join("".join(said(*piece) for piece in words.pieces(row)) for row in part.split(chr(10)))}</p>'
        for first, part in zip([True] + [False] * len(text or ''), words.paragraphs(text)))


def opened(href: str) -> tuple:
    """What a link in a reader's text opens: ``(place, post id, address outside the program)``, one of them."""
    own = href if href.startswith('/') else ''
    for site in words.OWN_HOSTS:
        own = own or (href.split(site, 1)[1] if re.match(rf'https?://{re.escape(site)}/', href) else '')
    post = _POST_PATH.match(own.split('#')[0].split('?')[0].rstrip('/'))
    if post:
        return None, int(post[1]), ''
    place = linked_place(own) if own else None
    return place, None, '' if place else (f'{words.SITE}{href}' if href.startswith('/') else href)


def open_outside(url: str) -> None:
    if re.match(r'https?://', url):
        QDesktopServices.openUrl(QUrl(url))


# --- what a correction changed ---------------------------------------------------------------------

def _strong(kind: str) -> tuple:
    """The ground and the ink of a word taken out, or put in."""
    if dark():
        return ('#7f1d1d', '#fecaca') if kind == OUT else ('#14532d', '#bbf7d0')
    return ('#fecaca', '#991b1b') if kind == OUT else ('#bbf7d0', '#166534')


def _pale(kind: str) -> str:
    if dark():
        return '#3f2a2e' if kind == OUT else '#1f3a2b'
    return '#fdeaea' if kind == OUT else '#e6f6ec'


def marked_line(pieces: Iterable) -> str:
    """A line of a corrected page with its changes in their places."""
    out = []
    for kind, text in pieces:
        if kind in (OUT, IN):
            ground, ink = _strong(kind)
            struck = 'text-decoration:line-through;' if kind == OUT else ''
            out.append(f'<span style="background-color:{ground};color:{ink};{struck}">&nbsp;{escape(text)}&nbsp;</span>')
        else:
            out.append(escape(text))
    return ' '.join(out)


def whole_side(pieces: Iterable, marks: bool) -> str:
    """One of the two readings, whole; with *marks*, the words the other does not have on a pale ground."""
    return ''.join(text_lines_to_html(text) if kind == SAME or not marks else
                   f'<span style="background-color:{_pale(kind)}">{text_lines_to_html(text)}</span>'
                   for kind, text in pieces) or '—'


# --- boxes -----------------------------------------------------------------------------------------

def column(*parts: Any, gap: int = 8, margins: tuple = (0, 0, 0, 0), box: Optional[QWidget] = None) -> QWidget:
    """Widgets one under another; a pair is a widget and its stretch. *margins*: leading, top, trailing, bottom.
    *box*: the widget they are laid in, a new one when left out."""
    box = box or QWidget()
    layout = QVBoxLayout(box)
    lead, top, trail, bottom = margins
    if QApplication.isRightToLeft():
        lead, trail = trail, lead
    layout.setContentsMargins(lead, top, trail, bottom)
    layout.setSpacing(gap)
    for part in parts:
        if part is not None:
            widget, stretch = part if isinstance(part, tuple) else (part, 0)
            layout.addWidget(widget, stretch)
    return box


def emptied(layout: Any) -> Any:
    """*layout* with nothing in it. What was there is out of sight at once, and gone when Qt comes to it."""
    while layout.count():
        widget = layout.takeAt(0).widget()
        if widget is not None:
            widget.hide()
            widget.deleteLater()
    return layout


def scrolled(inner: QWidget) -> QScrollArea:
    area = QScrollArea()
    area.setWidgetResizable(True)
    area.setFrameShape(QFrame.Shape.NoFrame)
    area.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
    area.setWidget(inner)
    inner.setAutoFillBackground(False)
    area.viewport().setAutoFillBackground(False)
    return area


def button(text: str, on_click: Optional[Callable] = None, icon_name: Optional[str] = None, *, tip: str = '',
           checked: Optional[bool] = None) -> QPushButton:
    """A flat button; *checked*: one that stays pressed."""
    made = flat(QPushButton(text), icon_name, tip=tip or None)
    made.setAutoDefault(False)
    if checked is not None:
        made.setCheckable(True)
        made.setChecked(checked)
    if on_click:
        made.clicked.connect(lambda _checked=False: on_click())
    return made


def main_button(text: str, on_click: Callable) -> QPushButton:
    made = QPushButton(text)
    made.setAutoDefault(False)
    theme.set_role(made, theme.PRIMARY_ROLE)
    made.clicked.connect(lambda _checked=False: on_click())
    return made


# --- pictures --------------------------------------------------------------------------------------

def square(painter: QPainter, tile: QRect, pixmap: Optional[QPixmap], kind: str, owner: QWidget) -> None:
    """A picture's upper part filling *tile*, or the icon of what the item is on a quiet ground."""
    painter.setPen(Qt.PenStyle.NoPen)
    painter.setBrush(QColor('#2f3337' if dark() else '#eceff1'))
    painter.drawRoundedRect(QRectF(tile), 4, 4)
    if pixmap is None or pixmap.isNull():
        inset = round(tile.width() * .28)
        icon(ICONS[kind], owner, colour=tones().muted_text).paint(painter, tile.adjusted(inset, inset, -inset, -inset))
        return
    side = min(pixmap.width(), pixmap.height())
    # A leaf's upper margin says nothing: a tall one is shown from a little below its edge
    top = min(round(.12 * pixmap.height()), pixmap.height() - side) if pixmap.height() >= 1.2 * side else 0
    painter.drawPixmap(tile, pixmap, QRect((pixmap.width() - side) // 2, top, side, side))


class PictureView(QWidget):
    """A picture as large as its place allows, whole; words where there is none."""

    def __init__(self, least: int = 220):
        super().__init__()
        self._pixmap: Optional[QPixmap] = None
        self._text = ''
        self.setMinimumSize(least, 120)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)

    def show_picture(self, pixmap: Optional[QPixmap], text: str = '') -> None:
        self._pixmap, self._text = pixmap, text
        self.update()

    def shown(self) -> bool:
        return self._pixmap is not None and not self._pixmap.isNull()

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        painter.fillRect(self.rect(), QColor('#26292c' if dark() else '#eceff1'))
        if self.shown():
            size = self._pixmap.size().scaled(self.size(), Qt.AspectRatioMode.KeepAspectRatio)
            painter.drawPixmap(QRect((self.width() - size.width()) // 2, (self.height() - size.height()) // 2,
                                     size.width(), size.height()), self._pixmap)
        elif self._text:
            painter.setPen(QColor(tones().muted_text))
            painter.drawText(self.rect().adjusted(8, 8, -8, -8),
                             Qt.AlignmentFlag.AlignCenter | Qt.TextFlag.TextWordWrap, self._text)
        painter.end()


class ManuscriptPicture(QWidget):
    """One manuscript's picture under its shelfmark. *arrows*: with its other images, and what else the post is
    about under it; without, a tile among others."""

    def __init__(self, window: Any, pictures: Pictures, places: tuple, open_place: Callable[[Place], None], *,
                 view_place: Optional[Callable[[Place], None]] = None, least: int = 220):
        super().__init__()
        self._window, self._pictures, self._open = window, pictures, open_place
        self.place: Place = places[0]
        self._name = bold('')
        self._count = QuietLabel('', whole=True)
        right = QApplication.isRightToLeft()
        # Drawn, as Browse's: "‹" is turned round in a line that runs from the right
        self._prev = button('', lambda: self._step(-1), 'chevron_right' if right else 'chevron_left', tip=tr('Previous image'))
        self._next = button('', lambda: self._step(1), 'chevron_left' if right else 'chevron_right', tip=tr('Next image'))
        self._arrows = Group(self._prev, self._next)
        self.browse = button(tr('Open in Browse'), lambda: self._open(self.place), 'auto_stories')
        tools = [self.browse]
        if view_place:
            tools.insert(0, button('', lambda: view_place(self.place), 'visibility', tip=tr('View Document')))
        self.view = PictureView(least)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(4)
        layout.addWidget(self._bar(tools))
        layout.addWidget(self.view, 1)
        if len(places) > 1:
            self.chips = [button(f'{LTR}{shelfmark_of(window, place)}{END}', lambda p=place: self.show_place(p))
                          for place in places]
            layout.addWidget(line(QuietLabel(tr('Also here:'), whole=True), *self.chips))
        pictures.ready.connect(self._came)
        self.show_place(self.place)

    def _bar(self, tools: list) -> QWidget:
        return line(Group(self._name, self._count, gap=6), self._arrows, after=(Group(*tools),))

    def show_place(self, place: Place) -> None:
        self.place = place
        self._draw()

    def _where(self) -> tuple:
        """Which image it is, and of how many; 0 for what is not known (yet)."""
        picture = self._pictures.get(self.place, PANE)
        return ((picture.number if picture else 0) or self.place.page or 0), picture.total if picture else 0

    def _settled(self) -> bool:
        """Whether the picture has come, or there is none."""
        return self._pictures.get(self.place, PANE) is not None

    def _step(self, by: int) -> None:
        number, total = self._where()
        if total:
            self.show_place(replace(self.place, page=min(max(1, (number or 1) + by), total)))

    def _came(self, key: tuple) -> None:
        if key == Pictures.key(self.place, PANE):
            self._draw()

    def _draw(self) -> None:
        place = self.place
        picture = self._pictures.get(place, PANE)
        self._name.setText(f'{LTR}{shelfmark_of(self._window, place)}{END}')
        self.browse.setEnabled(bool(place.sys_id or place.shelfmark))
        number, total = self._where()
        if total:
            number = number or 1
        text = words.image_name(replace(place, page=number), tr) if number else ''
        if total > 1:
            text = tr('image {n} of {m}').format(n=number, m=total)
            if place.volume:
                text = f'{tr("Volume")} {place.volume_number}, {text}'
        self._count.setText(text if place.page or total > 1 else '')
        self._count.setVisible(bool(self._count.full_text))
        self._arrows.setVisible(total > 1)
        self._prev.setEnabled(number > 1)
        self._next.setEnabled(number < total)
        self.view.show_picture(picture.pixmap if picture else None,
                               tr('Loading...') if picture is None else tr('No image'))
        self.view.setAccessibleName(byline(shelfmark_of(self._window, place), text))


# --- choices ---------------------------------------------------------------------------------------

class Choice(QAbstractButton):
    """One of a few things a window writes: its icon and name, and under them what it is for."""
    PAD, ICON, GAP = 10, 18, 6

    def __init__(self, key: str, icon_name: str, name: str, what: str):
        super().__init__()
        self.key, self._icon, self._what = key, icon_name, what
        self.setText(name)
        self.setCheckable(True)
        self.setAccessibleName(name)
        self.setAccessibleDescription(what)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        policy = QSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)      # Fixed: never a second line
        policy.setHeightForWidth(True)
        self.setSizePolicy(policy)

    def _name_font(self) -> QFont:
        font = QFont(self.font())
        font.setBold(True)
        return font

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        name, what = QFontMetrics(self._name_font()), self.fontMetrics()
        width = max(self.ICON + self.GAP + name.horizontalAdvance(self.text()), what.horizontalAdvance(self._what))
        return QSize(width + 2 * self.PAD + 4, max(self.ICON, name.height()) + what.height() + 2 * self.PAD - 2)

    def minimumSizeHint(self) -> QSize:  # noqa: N802 - Qt API
        """Its name, and the longest word of what it is for: in less room than its line that one takes two."""
        name = self.ICON + self.GAP + QFontMetrics(self._name_font()).horizontalAdvance(self.text())
        longest = max((self.fontMetrics().horizontalAdvance(word) for word in self._what.split()), default=0)
        return QSize(max(name, longest) + 2 * self.PAD + 4, self.sizeHint().height())

    def heightForWidth(self, width: int) -> int:  # noqa: N802 - Qt API
        what = self.fontMetrics()
        lines = what.boundingRect(QRect(0, 0, max(1, width - 2 * self.PAD), 10000), int(Qt.TextFlag.TextWordWrap), self._what)
        return self.sizeHint().height() + max(0, lines.height() - what.height())

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        shades, on, right = tones(), self.isChecked(), self.isRightToLeft()
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        edge = 2 if on else 1
        painter.setPen(QPen(QColor(shades.toggle_on_border if on else shades.quiet_focus if self.hasFocus()
                                   else shades.quiet_border), edge))
        painter.setBrush(QColor(shades.toggle_on_bg if on else shades.quiet_hover if self.underMouse() else shades.quiet_bg))
        painter.drawRoundedRect(QRectF(self.rect()).adjusted(edge / 2, edge / 2, -edge / 2, -edge / 2), 4, 4)
        inner = self.rect().adjusted(self.PAD, self.PAD - 3, -self.PAD, -(self.PAD - 3))
        name = QFontMetrics(self._name_font())
        top = max(self.ICON, name.height())
        side = (Qt.AlignmentFlag.AlignRight if right else Qt.AlignmentFlag.AlignLeft) | Qt.AlignmentFlag.AlignAbsolute
        x = inner.right() - self.ICON + 1 if right else inner.left()
        ink = shades.toggle_on_text if on else shades.quiet_text
        icon(self._icon, self, colour=ink).paint(painter, QRect(x, inner.top() + (top - self.ICON) // 2, self.ICON, self.ICON))
        words_box = QRect(inner.left(), inner.top(), inner.width() - self.ICON - self.GAP, top)
        if not right:
            words_box.moveRight(inner.right())
        painter.setPen(QColor(ink))
        painter.setFont(self._name_font())
        painter.drawText(words_box, int(side | Qt.AlignmentFlag.AlignVCenter), self.text())
        painter.setFont(self.font())
        painter.setPen(QColor(shades.muted_text))
        painter.drawText(inner.adjusted(0, top, 0, 0), int(side | Qt.AlignmentFlag.AlignTop) | int(Qt.TextFlag.TextWordWrap),
                         self._what)
        painter.end()


class Choices(QWidget):
    """The choices in one row, one of them on; ``changed(key)`` is called when another is chosen."""

    def __init__(self, items: Iterable[tuple], on: str, changed: Callable[[str], None]):
        super().__init__()
        self._group = QButtonGroup(self)
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(8)
        self.buttons = {}
        for key, name, what in items:
            choice = Choice(key, ICONS[key], tr(name), tr(what))
            choice.setChecked(key == on)
            self._group.addButton(choice)
            self.buttons[key] = choice
            row.addWidget(choice, 1)
        self._group.buttonToggled.connect(lambda made, is_on: changed(made.key) if is_on else None)

    def chosen(self) -> str:
        return self._group.checkedButton().key


__all__ = ['CORRECTION', 'ICONS', 'JOIN', 'NOTE', 'PUZZLE', 'at_start', 'author_name', 'bold', 'button', 'byline',
           'Choice', 'Choices', 'column', 'dark', 'emptied', 'isolated', 'KindLabel', 'lang', 'leading', 'main_button',
           'ManuscriptPicture', 'marked_line', 'open_outside', 'opened', 'PictureView', 'scrolled', 'shelfmark_of',
           'square', 'text_html', 'Title', 'tones', 'whole_side', 'Words']
