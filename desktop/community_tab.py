# -*- coding: utf-8 -*-
"""The Community tab: what readers found, asked, joined, corrected and noted, as the website's page shows it.

A line of the kinds, a list, and beside it whatever is chosen in the list, whole (desktop/community_panes.py).
"Ask a question" and "Share a finding" open the form (desktop/community_share.py). For who is signed in, "Mine"
holds what is new for them and all that is theirs, with where each stands.

The data comes through ``Loader`` (desktop/community_refresh.py), off the UI thread. A part that could not be
read is said to be so and never shown as empty; a kind that has nothing has no number beside it. The rules for
what an item is, how it is said and in which order it stands are shared with the website (shared/community.py,
shared/community_words.py). Tests: tests/test_community_tab_qt.py, tests/test_community_tab_off_ui_thread.py.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from html import escape
from typing import Any, Callable, Iterable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QRect, QRectF, QSize, Qt, QTimer
from PyQt6.QtGui import (
    QAbstractTextDocumentLayout, QColor, QFont, QFontMetrics, QGuiApplication, QPainter, QPalette, QTextDocument,
    QTextLayout, QTextOption)
from PyQt6.QtWidgets import (
    QAbstractItemView, QButtonGroup, QGridLayout, QHBoxLayout, QLabel, QListWidget, QListWidgetItem, QPushButton,
    QSplitter, QStackedWidget, QStyle, QStyledItemDelegate, QStyleOptionViewItem, QVBoxLayout, QWidget)

from desktop import browse_hit, theme
from desktop import community_actions as actions
from desktop.browse_bars import Group, Panel, QuietLabel, flat, line
from desktop.community_manuscript import IMAGE, Manuscript
from desktop.community_panes import STATUS_WORDS, pane_for
from desktop.community_parts import (
    CORRECTION, JOIN, LTR, NOTE, PUZZLE, author_name, bold, button, byline, column, emptied, isolated, lang, leading, main_button,
    marked_line, open_outside, opened, shelfmark_of, square, tones)
from desktop.community_pictures import ROW, Pictures
from desktop.community_refresh import Account, Loader, Shown, account_of
from desktop.help_button import help_button
from desktop.widgets.icons import icon, set_icon
from genizah_core import get_logger, load_app_config, save_app_config, tr
from shared import community as model
from shared import community_notices as notices
from shared import community_words as words
from shared.community import (
    CORRECTIONS, FINDING, JOINS, NOTES, POSTS, QUESTION, Community, CorrectedManuscript, JoinGroup, Note, Place, Post,
    Puzzle)
from shared.text_changes import brief

logger = get_logger(__name__)

ALL, FINDINGS, QUESTIONS, JOINED, CORRECTED, NOTED, MINE = (
    'all', 'findings', 'questions', 'joins', 'corrections', 'notes', 'mine')
#: The kinds in the bar, the part of the community each needs, and its name.
VIEWS = ((ALL, '', 'All'), (FINDINGS, POSTS, 'Findings'), (QUESTIONS, POSTS, 'Questions'), (JOINED, JOINS, 'Joins'),
         (CORRECTED, CORRECTIONS, 'Corrected readings'), (NOTED, NOTES, 'Notes'), (MINE, '', 'Mine'))
NOTICE, HEADING = 'notice', 'heading'
#: Up to when each reader has seen their notices, in the program's settings: {account: moment}.
SEEN_KEY = 'community_notices_seen'
#: How the reader takes part: what, where, its icon, and what the button opens.
WAYS = (('Correct a reading', 'On a manuscript page, press Edit.', 'edit', 'browse'),
        ('Propose a join', 'In the Joins Lab, mark a fragment that fits.', 'tool:joins', 'joins'),
        ('Publish a puzzle', 'Lay the pieces together in the Fragment Puzzle.', 'tool:puzzle', 'puzzle'),
        ('Leave a note', 'On a manuscript page, press Comment or ask.', 'comment', 'browse'))


# --- the rows --------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Row:
    """One line of the list: an item, a notice, or a heading over the rows after it."""
    kind: str
    key: tuple = ()
    title: str = ''
    by: str = ''
    lead: str = ''              # a line under the title: what was written,
    change: tuple = ()          # or the first change of a correction, as pieces
    far: str = ''               # at the title's far end
    picture: Any = None         # a Place, or a puzzle's address
    item: Any = None


def key_of(item: Any) -> tuple:
    if isinstance(item, Post):
        return 'post', item.id
    if isinstance(item, CorrectedManuscript):
        return 'correction', min(item.versions)
    if isinstance(item, JoinGroup):
        return 'join', item.joins[0].id
    return ('puzzle' if isinstance(item, Puzzle) else 'note'), item.id


def row_of(item: Any, window: Any, mine: bool = False) -> Row:
    """*item* as a row; *mine*: in the reader's own list, where it stands takes the place of their name."""
    key, day = key_of(item), words.day(item.created_at, lang())
    if isinstance(item, Post):
        kind, state = words.kind_word(item, tr), author_name(item.author, item.anonymous)
        answers = words.answers_text(item.replies, item.kind == QUESTION, tr) if item.replies else ''
        if mine:
            state = '' if item.kind == QUESTION else tr('in the list for all')
        return Row(item.kind, key, item.title or tr(words.KIND_WORDS[item.kind]), byline(kind, state, day, answers),
                   far=tr('Pinned') if item.pinned else '', picture=item.places[0] if item.places else None, item=item)
    who = author_name(item.author)
    if isinstance(item, CorrectedManuscript):
        first, places = model.first_change(item)
        change, images = brief(first), len(item.pages)
        said = '' if change else tr('Only the line breaks changed') if first.same_words else tr('Most of the page read anew')
        return Row(CORRECTION, key, shelfmark_of(window, item.place), byline(
            tr('Corrected reading'), tr(STATUS_WORDS.get(item.status, item.status)) if mine else who, day,
            tr('{n} images').format(n=images) if images > 1 else ''), lead=said, change=change,
            far='' if not change else tr('1 place') if places == 1 else tr('{n} places').format(n=places),
            picture=item.place, item=item)
    if isinstance(item, Note):
        state = (tr('in the list for all') if item.public else tr('only you see it')) if mine else who
        return Row(NOTE, key, shelfmark_of(window, item.place), byline(
            tr('Note'), state, day, words.image_name(item.place, tr) if item.place.page else ''),
            lead=words.plain(item.text, 200), picture=item.place, item=item)
    if isinstance(item, Puzzle):
        marks = ' + '.join(item.shelfmarks)
        return Row(PUZZLE, key, item.title or marks or tr('Puzzle'), byline(tr('Puzzle'), '' if mine else who, day),
                   lead=words.plain(item.notes, 200) or (marks if item.title else ''), picture=item.thumbnail or None, item=item)
    names = ' + '.join(shelfmark_of(window, place) for place in item.places)
    return Row(JOIN, key, names, byline(tr(words.JOIN_WORDS.get(item.kind, 'Possible join')), '' if mine else who, day),
               lead=words.plain(' '.join(item.notes), 200), picture=item.places[0], item=item)


def items_of(view: str, community: Community) -> list:
    """The items of one kind, in the list's order. Of all of them, the open questions come first: they wait."""
    if view in (ALL, MINE):
        first = list(community.open_questions) if view == ALL else []
        rest = [item for item in (*community.posts, *community.corrections, *community.notes, *community.joins,
                                  *community.puzzles) if item not in first]
        return first + model.newest_first(rest)
    return list({FINDINGS: community.findings, QUESTIONS: community.questions, JOINED: words.joined(community),
                 CORRECTED: community.corrections, NOTED: community.notes}[view])


def count_of(view: str, community: Community) -> int:
    """The number beside a kind, as the website counts them; 0 draws none."""
    if view == CORRECTED:
        return community.corrected_pages
    return 0 if view in (ALL, MINE) else len(items_of(view, community))


def notice_row(notice: notices.Notice, new: bool, window: Any) -> Row:
    """What is new for the reader: an answer, or a review of a correction."""
    if notice.post is not None:
        about = byline(isolated(notice.post.title), isolated(words.who(notice.author, tr)), words.day(notice.at, lang()))
    else:
        images = f' ({", ".join(map(str, notice.pages))})' if notice.pages else ''
        about = byline(f'{LTR}{shelfmark_of(window, notice.place)}{images}\u2069', words.day(notice.at, lang()), notice.reason)
    key = ('post', notice.post.id) if notice.post is not None else ('correction', notice.item)
    return Row(NOTICE, (NOTICE, *key), words.notice_headline(notice, tr), about, far=tr('New') if new else '', item=notice)


# --- how a row is drawn ----------------------------------------------------------------------------

class RowDelegate(QStyledItemDelegate):
    """A row: its picture, its title and, under it, what it says and whose it is."""
    PICTURE, PAD = 54, 8

    def __init__(self, view: QListWidget, pictures: Pictures):
        super().__init__(view)
        self._pictures = pictures

    @staticmethod
    def _bold(font: QFont) -> QFont:
        font = QFont(font)
        font.setBold(True)
        return font

    def _line(self, font: QFont) -> int:
        return QFontMetrics(self._bold(font)).height() + 1

    def sizeHint(self, option, index):  # noqa: N802 - Qt API
        row, height = index.data(Qt.ItemDataRole.UserRole), self._line(option.font)
        if row is None or row.kind == HEADING:
            return QSize(100, height + self.PAD + 4)
        if row.kind == NOTICE:
            return QSize(100, 2 * height + 2 * self.PAD)
        return QSize(100, max(self.PICTURE, 3 * height) + 2 * self.PAD)

    def paint(self, painter: QPainter, option, index):
        row = index.data(Qt.ItemDataRole.UserRole)
        if row is None:
            return super().paint(painter, option, index)
        style = QStyleOptionViewItem(option)
        self.initStyleOption(style, index)
        box, shades = option.rect, tones()
        right = option.direction == Qt.LayoutDirection.RightToLeft
        ink, muted = style.palette.color(QPalette.ColorRole.Text), QColor(shades.muted_text)
        near = (Qt.AlignmentFlag.AlignRight if right else Qt.AlignmentFlag.AlignLeft) | Qt.AlignmentFlag.AlignAbsolute \
            | Qt.AlignmentFlag.AlignVCenter
        far = (Qt.AlignmentFlag.AlignLeft if right else Qt.AlignmentFlag.AlignRight) | Qt.AlignmentFlag.AlignAbsolute \
            | Qt.AlignmentFlag.AlignVCenter
        thick, height = self._bold(option.font), self._line(option.font)
        painter.save()
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        if row.kind == HEADING:
            painter.setFont(thick)
            painter.setPen(ink)
            painter.drawText(box.adjusted(self.PAD, 4, -self.PAD, 0), int(near), row.title)
            painter.restore()
            return
        if option.state & QStyle.StateFlag.State_Selected:
            painter.fillRect(box, QColor(shades.row_selected))
        elif option.state & QStyle.StateFlag.State_MouseOver:
            painter.fillRect(box, QColor(shades.flat_hover))
        painter.setPen(QColor(shades.disabled_border))
        painter.drawLine(box.bottomLeft(), box.bottomRight())
        side = self.PICTURE if row.kind != NOTICE else 20
        x = box.right() - self.PAD - side + 1 if right else box.left() + self.PAD
        tile = QRect(x, box.top() + self.PAD, side, side)
        if row.kind == NOTICE:
            name = 'comment' if row.item.post is not None else 'check_circle' if row.item.kind == notices.APPROVED else 'edit_note'
            icon(name, self.parent(), colour=shades.toggle_on_text).paint(painter, tile)
        else:
            picture = self._pictures.get(row.picture, ROW) if row.picture else None
            square(painter, tile, picture.pixmap if picture else None, row.kind, self.parent())
        width = box.width() - side - 3 * self.PAD
        x = box.left() + self.PAD if right else tile.right() + self.PAD + 1
        y = box.top() + self.PAD - 2
        metrics = QFontMetrics(thick)
        if row.far:
            painter.setFont(option.font)
            painter.setPen(muted)
            painter.drawText(QRect(x, y, width, height), int(far), row.far)
        room = width - (QFontMetrics(option.font).horizontalAdvance(row.far) + self.PAD if row.far else 0)
        painter.setFont(thick)
        painter.setPen(ink)
        two = not (row.lead or row.change) and row.kind != NOTICE
        for n, text in enumerate(self._wrapped(row.title, thick, metrics, room, 2 if two else 1)):
            painter.drawText(QRect(x if not right else x + width - room, y + n * height, room, height), int(near), text)
        painter.setFont(option.font)
        if row.change:
            self._draw_change(painter, row.change, option, QRect(x, y + height + 1, width, height + 1), ink)
        elif row.lead:
            painter.setPen(ink)
            painter.drawText(QRect(x, y + height, width, height), int(near), isolated(
                option.fontMetrics.elidedText(row.lead, Qt.TextElideMode.ElideRight, width)))
        painter.setPen(muted)
        painter.drawText(QRect(x, box.bottom() - self.PAD - height + 3, width, height), int(near),
                         option.fontMetrics.elidedText(row.by, Qt.TextElideMode.ElideRight, width))
        painter.restore()

    @staticmethod
    def _wrapped(text: str, font: QFont, metrics: QFontMetrics, width: int, most: int) -> list:
        """*text* on up to *most* lines, the last cut where there is more, each in the text's direction."""
        # "T-S" is one word: Qt would break the line at its hyphen
        whole = text.replace('T-S', 'T\u2011S')
        layout, starts = QTextLayout(whole, font), []
        layout.beginLayout()
        while len(starts) < most:
            row = layout.createLine()
            if not row.isValid():
                break
            row.setLineWidth(width)
            starts.append((row.textStart(), row.textLength()))
        layout.endLayout()
        open_ = '\u2067' if words.direction(text) == 'rtl' else '\u2066'
        out = []
        for n, (start, length) in enumerate(starts):
            piece = text[start:start + length].strip() if n < len(starts) - 1 else metrics.elidedText(
                text[start:].strip(), Qt.TextElideMode.ElideRight, width)
            out.append(f'{open_}{piece}\u2069')
        return out

    @staticmethod
    def _draw_change(painter: QPainter, change: tuple, option, box: QRect, ink: QColor) -> None:
        document = QTextDocument()
        document.setDefaultFont(option.font)
        document.setDocumentMargin(0)
        layout = QTextOption()
        layout.setTextDirection(option.direction)
        layout.setWrapMode(QTextOption.WrapMode.NoWrap)
        document.setDefaultTextOption(layout)
        document.setHtml(f'<span dir="rtl">\u2067{marked_line(change)}\u2069</span>')
        document.setTextWidth(box.width())
        # A reading too long for the row loses its end, in a window of either direction
        over = max(0.0, document.idealWidth() - box.width())
        painter.save()
        painter.translate(box.x() - over, box.y())
        painter.setClipRect(QRectF(over, 0, box.width(), box.height()))
        context = QAbstractTextDocumentLayout.PaintContext()
        context.palette.setColor(QPalette.ColorRole.Text, ink)
        document.documentLayout().draw(painter, context)
        painter.restore()


class RowList(QListWidget):
    """The list of rows. ``chosen(row)`` is called when another row is chosen."""

    def __init__(self, pictures: Pictures, chosen: Callable[[Row], None]):
        super().__init__()
        self._chosen = chosen
        self._pictures = pictures
        self.setItemDelegate(RowDelegate(self, pictures))
        self.setVerticalScrollMode(QAbstractItemView.ScrollMode.ScrollPerPixel)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setMouseTracking(True)
        self.setAccessibleName(tr('Community'))
        pictures.ready.connect(self._came)
        self.currentItemChanged.connect(self._changed)
        self.verticalScrollBar().valueChanged.connect(lambda _value: pictures.leave_rows())

    def _came(self, _key: tuple) -> None:
        self.viewport().update()

    def _changed(self, item: Optional[QListWidgetItem], _before: Optional[QListWidgetItem]) -> None:
        if item is not None:
            self._chosen(item.data(Qt.ItemDataRole.UserRole))

    def rows(self) -> list:
        return [self.item(n).data(Qt.ItemDataRole.UserRole) for n in range(self.count())]

    def fill(self, rows: Iterable[Row], key: Optional[tuple]) -> Optional[Row]:
        """Show *rows*, with the one of *key* chosen where it is, else the first; which one it is."""
        self.blockSignals(True)
        try:
            at = self.verticalScrollBar().value()
            self.clear()
            for row in rows:
                item = QListWidgetItem(row.title)       # found by typing its first letters
                item.setData(Qt.ItemDataRole.UserRole, row)
                item.setData(Qt.ItemDataRole.AccessibleTextRole, byline(row.title, row.lead, row.by))
                if row.kind == HEADING:
                    item.setFlags(Qt.ItemFlag.NoItemFlags)
                else:
                    item.setToolTip(f'<div>{escape(row.title)}</div>')      # its words, never as tags
                self.addItem(item)
            shown = self.rows()
            wanted = next((n for n, row in enumerate(shown) if key and row.key == key), None)
            first = min((n for n, row in enumerate(shown) if row.kind != HEADING),
                        key=lambda n: shown[n].kind == NOTICE, default=None)     # a notice where there is nothing else
            chosen = wanted if wanted is not None else first
            if chosen is None:
                return None
            self.setCurrentRow(chosen)
            if wanted is not None:
                self.verticalScrollBar().setValue(at)
                self.scrollToItem(self.item(chosen))
            return shown[chosen]
        finally:
            self.blockSignals(False)

    def choose(self, key: tuple) -> bool:
        for n, row in enumerate(self.rows()):
            if row.key == key:
                self.setCurrentRow(n)
                self.scrollToItem(self.item(n))
                return True
        return False


# --- the tab ---------------------------------------------------------------------------------------

class CommunityTab(QWidget):
    """The tab itself. ``window_`` is the program's window: its client, its catalogue, and its ways to open a
    manuscript."""

    def __init__(self, window: Any):
        super().__init__()
        self.window_ = window
        self.view = ALL
        self.shown = Shown(final=False)
        self.account = Account()
        self.drafts: dict = {}          # (account, post) -> (the answer being written, without a name)
        self.sending: set = set()       # those of them that are on their way to the server
        self.pictures = Pictures(window, self)
        self.side = IMAGE               # what is shown of an item's manuscript, until the program closes
        self.loader = Loader(window, self.show_community, self)
        self._chosen: dict = {}         # view -> the key of the row chosen in it
        self._want: Optional[tuple] = None
        self._read = False              # whether the server was asked since the program opened
        self._pane: Optional[QWidget] = None
        self._row: Optional[Row] = None
        layout = QVBoxLayout(self)
        layout.setContentsMargins(11, 11, 11, 6)
        layout.setSpacing(8)
        layout.addWidget(self._bar())
        self.stack = QStackedWidget()
        self.message = QWidget()
        QVBoxLayout(self.message).setContentsMargins(0, 0, 0, 0)
        self.list = RowList(self.pictures, self._choose)
        self.notice = QuietLabel('')
        self.notice_again = button(tr('Load again'), self.refresh, 'refresh')
        self.notice_line = line(self.notice, after=(self.notice_again,))
        self.notice_line.setVisible(False)
        self.reader = QWidget()
        QVBoxLayout(self.reader).setContentsMargins(0, 0, 0, 0)
        split = QSplitter(Qt.Orientation.Horizontal)
        split.setChildrenCollapsible(False)
        # Right to left, the handle covers a pixel of the list
        split.addWidget(column(self.notice_line, (self.list, 1), gap=4, margins=(0, 0, 2, 0)))
        split.addWidget(self.reader)
        split.setStretchFactor(0, 0)
        split.setStretchFactor(1, 1)
        split.setSizes([380, 870])
        self.stack.addWidget(self.message)
        self.stack.addWidget(split)
        layout.addWidget(self.stack, 1)
        self._say_whole(tr('Loading...'))

    @property
    def client(self) -> Any:
        return self.window_.corrections_client

    # - the bar -
    def _bar(self) -> QWidget:
        self._group = QButtonGroup(self)
        self.kinds: dict = {}
        for view, _part, name in VIEWS:
            made = flat(QPushButton(tr(name)))
            made.setCheckable(True)
            made.setAutoDefault(False)
            made.setChecked(view == ALL)
            made.clicked.connect(lambda _on=False, v=view: self.show_view(v))
            self._group.addButton(made)
            self.kinds[view] = made
        self.kinds[MINE].setVisible(False)
        self.ask = main_button(tr('Ask a question'), lambda: self.share(QUESTION))
        self.offer = main_button(tr('Share a finding'), lambda: self.share(FINDING))
        for made, name in ((self.ask, 'help_outline'), (self.offer, 'lightbulb')):
            set_icon(made, name)
            theme.set_role(made, theme.PRIMARY_ROLE, narrow=True)
        self.sharing = Group(self.ask, self.offer, gap=6)
        self.again = button('', self.refresh, 'refresh', tip=tr('Refresh'))
        corner = QWidget()
        row = QHBoxLayout(corner)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(12)
        row.addWidget(line(Group(*self.kinds.values(), gap=4), after=(self.sharing, Group(self.again))), 1)
        row.addWidget(help_button(self.window_, 'community'), 0, Qt.AlignmentFlag.AlignTop)
        return Panel(corner, card=True)

    def _name_kinds(self) -> None:
        community, account = self.shown.community or Community(), self.account
        for view, _part, name in VIEWS:
            count = count_of(view, community)
            self.kinds[view].setText(tr(name) + (f'  {count}' if count else ''))
        self.kinds[MINE].setVisible(bool(account.id))
        new = len(self._new())
        if new:
            self.kinds[MINE].setText(f'{tr("Mine")}  ({tr("{n} new").format(n=new)})')

    # - reading -
    def refresh(self, want: Optional[tuple] = None, cached_only: bool = False) -> None:
        """Read everything again. *want*: the item to choose once it is there. *cached_only*: a sign-out."""
        self._read = self._read or not cached_only
        self._want = want or self._want
        self.account = account_of(self.client)
        if not cached_only:
            self.pictures.again()
        if self.shown.community is None:
            self.shown = Shown(account=self.account, final=False)
            self._fill()
        elif self.shown.final and self._row is not None:
            self._chosen[self.view] = self._row.key         # what is read now stays, whatever is newer
        self.loader.start(cached_only)

    def entered(self) -> None:
        """The tab is shown: its data is read the first time, and not before."""
        if not self._read:
            self.refresh()

    def updated(self, want: Optional[tuple] = None) -> None:
        """Something was saved elsewhere in the program."""
        if self._read or want:
            self.refresh(want)

    def show_community(self, shown: Shown) -> None:
        """What a fetch brought: first the rows kept on this computer, then the server's."""
        if shown.community is None and self.shown.community is not None:
            # No answer, or a sign-out, and nothing kept: what was read before is still the best there is
            shown = replace(self.shown, saved=shown.saved, final=True) if shown.account == self.shown.account else Shown(
                self.shown.community, account=shown.account, saved=shown.saved)
        self.shown, self.account = shown, shown.account
        if self.view == MINE and not self.account.id:
            self.view = ALL
        self.kinds[self.view].setChecked(True)
        self._name_kinds()
        self._fill()

    def show_view(self, view: str) -> None:
        self.view = view
        self.kinds[view].setChecked(True)
        self._fill()

    def voted(self, pane: QWidget, post: Post) -> None:
        """A vote for *post* was kept: the lists have its new number and place, without reading everything again.
        The pane it was pressed in, and the row that is chosen, stay."""
        if self.shown.community is None:
            return
        self.shown = replace(self.shown, community=self.shown.community.with_helpful(post.id, post.helpful),
                             mine=self.shown.mine.with_helpful(post.id, post.helpful))
        if self.reading(pane):
            self._shown_item = self.shown.community.post(post.id)
        if self._row is not None:
            self._chosen[self.view] = self._row.key
        self._fill()
        if self.loader.busy():              # it may have read the number from before the vote
            self.refresh()

    # - what is new -
    def _seen(self) -> str:
        kept = load_app_config().get(SEEN_KEY)
        return (kept.get(self.account.id) if isinstance(kept, dict) else None) or notices.first_seen()

    def _new(self) -> tuple:
        return self.shown.news.new(self._seen()) if self.account.id and self.shown.news.notices else ()

    def _mark_seen(self) -> None:
        kept = load_app_config().get(SEEN_KEY)
        save_app_config({SEEN_KEY: {**(kept if isinstance(kept, dict) else {}), self.account.id: self.shown.news.notices[0].at}})

    # - the list -
    def _rows(self) -> list:
        community = self.shown.community or Community()
        if self.view != MINE:
            return [row_of(item, self.window_) for item in items_of(self.view, community)]
        rows, new = [], self._new()
        if self.shown.news.notices:
            rows.append(Row(HEADING, title=tr('New for you') if new else tr('Updates')))
            rows += [notice_row(notice, notice in new, self.window_) for notice in self.shown.news.notices]
        mine = [row_of(item, self.window_, mine=True) for item in items_of(MINE, self.shown.mine)]
        if rows and mine:
            rows.append(Row(HEADING, title=tr('My contributions')))
        return rows + mine

    def _fill(self) -> None:
        shown, part = self.shown, next(part for view, part, _name in VIEWS if view == self.view)
        if shown.community is None:
            return self._say_whole(tr('The Community page could not be loaded'), tr(
                'No answer came from the server. Check the internet connection and try again.'), again=True) \
                if shown.final else self._say_whole(tr('Loading...'))
        rows = self._rows()
        failed = shown.mine.failed if self.view == MINE else shown.community.failed
        lacking = failed | shown.stale
        said = tr('No answer from the server. This is what was saved on this computer.') if shown.saved \
            else tr('Some of this could not be loaded now.') if lacking else ''
        if not rows:
            if part in failed:
                self._say_whole(tr('This part could not be loaded'), again=True)
            elif shown.saved:
                self._say_whole(tr('Nothing here yet.'), said, again=True)
            elif part in lacking or lacking and not part:       # All and Mine are of every part
                self._say_whole(said, again=True)
            elif not shown.final:
                self._say_whole(tr('Loading...'))
            elif self.view == MINE:
                self._say_whole(tr('Nothing here yet.'), tr('What you share, join, correct and note will be listed here.'), ways=True)
            else:
                self._say_whole(tr('Nothing here yet.'), ways=True)
            return
        self.notice.setText(said)
        self.notice_line.setVisible(bool(said))
        self.stack.setCurrentIndex(1)
        if self._want is not None:
            if any(row.key == self._want for row in rows):
                self._chosen[self.view], self._want = self._want, None
            elif shown.final:
                self._want = None
        row = self.list.fill(rows, self._chosen.get(self.view))
        if row is not None:
            self._choose(row, by_reader=False)
        if self.view == MINE and self._new():
            self._mark_seen()               # the rows say what is new until the list is drawn again
            self._name_kinds()

    def _choose(self, row: Row, by_reader: bool = True) -> None:
        """Show what is chosen in the list."""
        if row is None or row.kind == HEADING:
            return
        if by_reader:
            self._chosen[self.view] = row.key
        item = self._noticed(row.item) if row.kind == NOTICE else row.item
        if self._row is not None and self._pane is not None and self._shown_item == item and self._for == self.account:
            self._row = row
            return                          # the same, unchanged: what was being read stays as it was
        self._row, self._shown_item, self._for = row, item, self.account
        self._put(pane_for(self, item) if item is not None else self._words(
            tr('This is no longer here'), tr('It was removed, or the address is not right.')))

    _shown_item: Any = None
    _for: Account = Account()

    def _noticed(self, notice: notices.Notice) -> Any:
        """What a notice is about: the post, or the reader's own correction."""
        if notice.post is not None:
            return self.shown.community.post(notice.post.id) or notice.post
        return self.shown.mine.correction(notice.item) or self.shown.community.correction(notice.item)

    def _put(self, pane: QWidget) -> None:
        for manuscript in self._pane.findChildren(Manuscript) if self._pane and not sip.isdeleted(self._pane) else ():
            manuscript.stop()
        self._pane = pane
        emptied(self.reader.layout()).addWidget(pane)

    def draft(self, post_id: int) -> tuple:
        """The answer this reader began to a post, and whether without a name. Another account never sees it; one
        begun signed out goes on with the account that is then signed in."""
        key = self.account.id, post_id
        begun = self.drafts.pop(('', post_id), None) if self.account.id else None
        if begun:
            own = self.drafts.get(key)
            self.drafts[key] = (f'{own[0]}\n\n{begun[0]}' if own else begun[0], begun[1])
        return self.drafts.get(key, ('', False))

    def reading(self, pane: QWidget) -> bool:
        """Whether *pane* is still what is shown."""
        return self._pane is pane and not sip.isdeleted(pane)

    # - instead of the list -
    def _words(self, title: str, text: str = '', again: bool = False, ways: bool = False) -> QWidget:
        said = bold(title, 3.0)
        said.setAlignment(Qt.AlignmentFlag.AlignHCenter)
        parts: list = [(QWidget(), 2), said]
        if text:
            more = QLabel(text)
            more.setWordWrap(True)
            more.setAlignment(Qt.AlignmentFlag.AlignHCenter)
            parts.append(more)
        if again:
            row = QWidget()
            across = QHBoxLayout(row)
            across.setContentsMargins(0, 0, 0, 0)
            across.addStretch()
            across.addWidget(main_button(tr('Load again'), self.refresh))
            across.addStretch()
            parts.append(row)
        box = column(*parts, gap=6)
        if ways:
            box.layout().addSpacing(18)
            box.layout().addWidget(self._ways(), 0, Qt.AlignmentFlag.AlignHCenter)
        box.layout().addStretch(3)
        return box

    def _say_whole(self, *what: Any, **more: Any) -> None:
        emptied(self.message.layout()).addWidget(self._words(*what, **more))
        self.stack.setCurrentIndex(0)

    def _ways(self) -> QWidget:
        """How a reader takes part."""
        box = QWidget()
        grid = QGridLayout(box)
        grid.setHorizontalSpacing(14)
        grid.setVerticalSpacing(8)
        grid.addWidget(bold(tr('Taking part')), 0, 0, 1, 2)
        for n, (name, where, sign, opens) in enumerate(WAYS, 1):
            grid.addWidget(button(tr(name), lambda o=opens: self.open_tool(o), sign), n, 0, leading())
            grid.addWidget(QuietLabel(tr(where), whole=True), n, 1)
        return box

    # - what the panes and the windows ask for -
    def write(self, need: str, work: Callable, then: Callable[[dict], None], pressed: Optional[QWidget] = None,
              failed: str = '', ended: Callable[[], None] = lambda: None) -> None:
        actions.write(self, self.client, need, work, then, pressed, failed, ended)

    def say(self, text: str) -> None:
        self.window_.statusBar().showMessage(text, 5000)

    def copy(self, text: str, said: str) -> None:
        QGuiApplication.clipboard().setText(text)
        self.say(said)

    def share(self, kind: str) -> None:
        from desktop.community_share import share
        share(self.window_, kind, parent=self)

    def edit_post(self, post: Post) -> None:
        from desktop.community_share import share
        share(self.window_, post.kind, parent=self, post=post)

    def open_place(self, place: Place) -> None:
        open_in_browse(self.window_, place)

    def view_place(self, place: Place) -> None:
        self.window_._open_document_result_dialog(shelfmark_of(self.window_, place), place.sys_id or None, place.page or 1)

    def open_desk(self, places: Iterable[Place]) -> None:
        """Every fragment of a join on the Reading Desk. One already open is asked about, as in Browse by
        Identification: they may join it, or take its place."""
        window = self.window_
        fragments = [{'sys_id': place.sys_id, 'shelfmark': shelfmark_of(window, place), 'sequence_order': n}
                     for n, place in enumerate((p for p in places if p.sys_id), 1)]
        joins = False
        if fragments and window.browse_reading_desk_active:
            from desktop.catalog_chosen import _join_the_desk
            joins = _join_the_desk(window, len(window.browse_reading_desk_state.entries))
        if not fragments or joins is None:
            return
        window._set_active_tab(window.browse_tab)
        if joins:
            window._browse_rd_take_from_shelf(fragments, '')
        else:
            window._browse_enter_reading_desk(fragments)

    def open_puzzle(self, puzzle: Puzzle) -> None:
        """A copy of a published puzzle, in the reader's own Fragment Puzzle."""
        window, client = self.window_, self.client

        def came(document: Any) -> None:
            # Saved here: the file of the saved puzzles belongs to the thread that opened it, which is this one
            from shared.puzzle_service import get_puzzle_service
            read = document is not None and not isinstance(document, Exception)
            saved = get_puzzle_service().save_document(document) if read else None
            if not saved:
                return actions.say(self, tr('The puzzle could not be opened. Try again later.'))
            window._open_puzzle_window()
            QTimer.singleShot(200, lambda: window._puzzle_window and window._puzzle_window._load_document(saved))
        actions.run(self, lambda: client.puzzle_join_copy(puzzle.id), came)

    def open_link(self, href: str) -> None:
        """A link in what a reader wrote: a manuscript opens in Browse, a post here, any other in the browser."""
        place, post, outside = opened(href)
        if place is not None:
            self.open_place(place)
        elif post is not None:
            self.show_post(post)
        else:
            open_outside(outside)

    def show_post(self, post_id: int) -> None:
        """A post that a text links to: here, or on the website when it is not among those read (older than
        the newest, or removed, which the website says)."""
        if (self.shown.community or Community()).post(post_id) is None:
            return open_outside(f'{words.SITE}{model.post_url(post_id)}')
        key = ('post', post_id)
        if self.view == ALL or not self.list.choose(key):
            self._chosen[ALL] = key
            self.show_view(ALL)

    def open_tool(self, name: str) -> None:
        if name == 'joins':
            self.window_.open_join_workbench()
        elif name == 'puzzle':
            self.window_._open_puzzle_window()
        else:
            self.window_._set_active_tab(self.window_.browse_tab)


def open_in_browse(window: Any, place: Place) -> None:
    """Open a manuscript in Browse, at its image and in its volume where they are named; a volume alone, at its
    first image."""
    if not place.sys_id:
        if place.shelfmark:
            window._browse_document_by_shelfmark(place.shelfmark)
        return
    result, searcher, image = {'sys_id': place.sys_id}, getattr(window, 'searcher', None), None
    if (place.page or place.volume) and searcher is not None:
        # Images are counted anew in each volume; the page's own header names its file and its volume. An image
        # without a page has the one before it
        page = searcher.get_browse_page(place.sys_id, p_num=place.page or 1, volume_ie=place.volume or None) or {}
        if page.get('full_header'):
            result.update(raw_header=page['full_header'], full_header=page['full_header'])
        else:                           # a manuscript without a transcription; none is in several volumes
            image = place.page
    with browse_hit.opening_at(window, image):
        window.open_result_in_browse(result)
    browse_hit.tell_shown_instead(window, place.sys_id, place.page)


def build(window: Any) -> CommunityTab:
    tab = CommunityTab(window)
    window.community_sharing = tab.sharing          # What's New points at it
    return tab


__all__ = ['ALL', 'CORRECTED', 'CommunityTab', 'FINDINGS', 'JOINED', 'MINE', 'NOTED', 'QUESTIONS', 'Row', 'RowList',
           'SEEN_KEY', 'VIEWS', 'build', 'count_of', 'items_of', 'key_of', 'notice_row', 'open_in_browse', 'row_of']
