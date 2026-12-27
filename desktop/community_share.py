# -*- coding: utf-8 -*-
"""What a reader writes to the others: the "Comment or ask" window of a manuscript, and the form of a post.

``comment_or_ask`` is the one way in from a manuscript (Browse, the Manuscript Viewer, a search result, the
comments window): a comment is written there and then, and a question or a finding goes on to the form with
what was typed. ``share`` is the form itself, for a new post or one being edited; a post that was sent is
shown on the Community tab.

A manuscript in several volumes has an image 1 in each, so what is saved names the volume too (``Place.volume``).
Saving is off the UI thread (desktop/community_actions.py). Tests: tests/test_community_share_qt.py.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Callable, Iterable, Optional

from PyQt6 import sip
from PyQt6.QtCore import QSize, Qt
from PyQt6.QtGui import QPainter
from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QDialog, QHBoxLayout, QLineEdit, QPlainTextEdit, QRadioButton, QVBoxLayout, QWidget)

from desktop import community_actions as actions
from desktop import theme
from desktop.browse_bars import Group, QuietLabel, line
from desktop.community_parts import (
    LTR, Choices, at_start, bold, button, column, emptied, main_button, scrolled, shelfmark_of, square)
from desktop.community_pictures import ROW, Pictures, images_of
from desktop.community_refresh import account_of
from desktop.shelfmark_picker import pick_shelfmark_option
from desktop.widgets.shelf_pick_button import ShelfPickButton
from genizah_core import get_logger, tr
from shared import community_store as store
from shared.community import FINDING, Place, Post, volume_of
from shared.community_words import (
    COMMENT, COMMENT_CHOICES, KIND_WORDS, POST_KINDS, image_name, with_shelfmark)
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

logger = get_logger(__name__)

#: The manuscripts offered under the shelfmark box, of those opened last.
RECENT_SHOWN = 5


def place_of(window: Any, sys_id: str, page: Optional[int] = None, volume: Optional[str] = None, shelfmark: str = '') -> Place:
    """A manuscript as it is saved: its shelfmark in the catalogue, and the volume where there are several."""
    sys_id = str(sys_id or '')
    place = Place(sys_id, shelfmark if shelfmark != 'Unknown' else '', page or None, volume_of(sys_id, volume) if volume else '')
    return replace(place, shelfmark=place.shelfmark or shelfmark_of(window, place))


def main_window_of(widget: QWidget) -> Any:
    """The program's window, from one opened over it."""
    main = widget
    while main is not None and not hasattr(main, 'create_community_tab'):
        main = getattr(main, '_app', None) or main.parent()         # the Manuscript Viewer has no parent
    return main


def _pictures(window: Any, owner: QWidget) -> Pictures:
    """The Community tab's pictures, so that none is fetched twice; a window's own before there is a tab."""
    return getattr(getattr(window, 'community_tab', None), 'pictures', None) or Pictures(window, owner)


def _foot(*buttons: QWidget, before: Iterable[QWidget] = ()) -> QWidget:
    return line(Group(*before) if before else QWidget(), after=(Group(*buttons, gap=8),))


class _Window(QDialog):
    """What both windows share: they go away once what was written in them is sent, and Escape asks nothing of an
    empty one."""

    def __init__(self, window: Any, parent: Optional[QWidget], title: str, size: tuple):
        super().__init__(parent or window)
        self.window_, self._writer = window, account_of(window.corrections_client).id
        self.cancel = button(tr('Cancel'), self.reject)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.setWindowTitle(title)
        grown, screen = theme.text_grown(), self.screen().availableGeometry()
        self.resize(min(round(size[0] * grown), screen.width() - 40), min(round(size[1] * grown), screen.height() - 80))

    def written(self) -> bool:
        raise NotImplementedError

    def _write(self, need: str, work: Callable[[Callable, str], dict], came: Callable[[dict], None], *held: QWidget) -> None:
        """Send it (``actions.write``). *held*: what cannot be used meanwhile: what is sent is what is written. A window over
        the Manuscript Viewer leaves the main one free, where another account can sign in: that is asked about."""
        client = self.window_.corrections_client
        now = account_of(client)
        if now.id not in ('', self._writer) and not actions.ask(
                self, tr('You have logged in to another account since you began writing.'), self.send.text(),
                tr('It will be sent from the account of {name}.').format(name=now.name)):
            return
        actions.write(self, client, need, work, came, (self.send, self.cancel, *held))

    def reject(self) -> None:
        if not self.cancel.isEnabled():
            return                      # being sent: it can no longer be taken back, and how it went is said here
        if self.written() and not actions.ask(self, tr('Close without sending?'), tr('Close'),
                                              tr('What you wrote will be lost.')):
            return
        super().reject()


# --- a comment, or on to a post --------------------------------------------------------------------

class CommentWindow(_Window):
    """A comment, a question or a finding about one manuscript."""

    def __init__(self, window: Any, place: Place, parent: Optional[QWidget] = None, on_saved: Optional[Callable] = None):
        super().__init__(window, parent, tr('Comment or ask'), (540, 350))
        self.place, self._on_saved = place, on_saved
        named = place.shelfmark or place.sys_id
        top = line(Group(bold(f'{LTR}{named}\u2069', 1.0), QuietLabel(image_name(place, tr) if place.page else '', whole=True), gap=8))
        # A question or a finding is for everyone, and My Library is the reader's alone
        self.choices = Choices([(key, name, what) for key, _icon, name, what, _box in COMMENT_CHOICES], COMMENT, self._choose)
        if not CORPUS_SYS_ID_RE.fullmatch(place.sys_id):
            self.choices.hide()         # never made visible here: with no parent yet, it would be a window for a moment
        self.this_page = QRadioButton(tr('This page only'))
        self.whole = QRadioButton(tr('Entire manuscript'))
        (self.this_page if place.page else self.whole).setChecked(True)
        self.scope = line(Group(self.this_page, self.whole, gap=14))
        self.text = QPlainTextEdit()
        self.text.setTabChangesFocus(True)
        self.private = QCheckBox(tr('Private comment (only visible to me)'))
        self.goes_on = QuietLabel(tr('You go on to the Community form, with the manuscript and your words in it.'))
        self.send = main_button(tr('Post the comment'), self._send)
        self.go_on = main_button(tr('Continue'), self._go_on)
        layout = QVBoxLayout(self)
        layout.setSpacing(10)
        for part in (top, self.choices, self.scope):
            layout.addWidget(part)
        layout.addWidget(self.text, 1)
        layout.addWidget(self.private)
        layout.addWidget(self.goes_on)
        layout.addWidget(_foot(self.cancel, self.send, self.go_on))
        self._choose(COMMENT)
        self.text.setFocus()

    def written(self) -> bool:
        return bool(self.text.toPlainText().strip())

    def _choose(self, kind: str) -> None:
        self.kind, comment = kind, kind == COMMENT
        box = tr(next(box for key, *_words, box in COMMENT_CHOICES if key == kind))
        self.text.setAccessibleName(box)
        self.text.setPlaceholderText(tr('Write your comment here...') if comment else
                                     tr(next(question for key, _what, question in POST_KINDS if key == kind)))
        self.scope.setVisible(comment and bool(self.place.page))
        for part in (self.private, self.send):
            part.setVisible(comment)
        for part in (self.goes_on, self.go_on):
            part.setVisible(not comment)

    def _send(self) -> None:
        text = self.text.toPlainText().strip()
        if not text:
            return actions.say(self, tr('Write something first.'))
        place, page = self.place, self.place.page if self.this_page.isChecked() else None
        public, scope = not self.private.isChecked(), 'page' if page else 'manuscript'

        def came(_result: dict) -> None:
            self.done(QDialog.DialogCode.Accepted)
            self.window_.statusBar().showMessage(tr('Comment submitted successfully'), 5000)
            _show(self.window_)
            if self._on_saved:
                self._on_saved()
        self._write(tr('Please login to add a comment.'),
                    lambda client_of, user: store.create_note(
                        client_of, user, place.sys_id, text, shelfmark=place.shelfmark or None, page=page, scope=scope,
                        public=public, volume=place.volume if page else None), came,
                    self.choices, self.scope, self.text, self.private)

    def _go_on(self) -> None:
        kind, place, text = self.kind, self.place, self.text.toPlainText().strip()
        parent = self.parentWidget()
        self.done(QDialog.DialogCode.Accepted)
        share(self.window_, kind, parent, (place,), text)


def comment_or_ask(window: Any, place: Place, parent: Optional[QWidget] = None, on_saved: Optional[Callable] = None) -> None:
    """Open the window on *place*. *on_saved*: called once a comment is saved. *window* is the program's own."""
    if actions.signed_in(parent or window, window.corrections_client, tr('Please login to add a comment.')):
        CommentWindow(window, place, parent, on_saved).open()


# --- the form of a post ----------------------------------------------------------------------------

class _Tile(QWidget):
    """A manuscript's picture, small."""

    def __init__(self, place: Place, pictures: Pictures):
        super().__init__()
        self._place, self._pictures = place, pictures
        self.setFixedSize(QSize(54, 54))
        pictures.ready.connect(self._came)
        self._pictures.get(place, ROW)

    def _came(self, key: tuple) -> None:
        if key == Pictures.key(self._place, ROW):
            self.update()

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        picture = self._pictures.get(self._place, ROW)
        square(painter, self.rect(), picture.pixmap if picture else None, FINDING, self)
        painter.end()


class ShareWindow(_Window):
    """A post: what it is, on which manuscripts, its title and its text."""

    def __init__(self, window: Any, kind: str, parent: Optional[QWidget] = None, places: Iterable[Place] = (), text: str = '',
                 post: Optional[Post] = None):
        super().__init__(window, parent, tr('Edit the post') if post else tr('Share with the community'), (660, 620))
        self.post = post
        self.places = list(post.places) if post else list(places)
        self.pictures = _pictures(window, self)
        self.totals: dict = {}          # (manuscript, volume) -> its images
        self.choices = Choices([(key, KIND_WORDS[key], what) for key, what, _question in POST_KINDS], post.kind if post else kind,
                               lambda _kind: self._ask())
        self.manuscripts = QVBoxLayout()
        self.manuscripts.setSpacing(6)
        holder = QWidget()
        holder.setLayout(self.manuscripts)
        self.manuscripts.setContentsMargins(0, 0, 0, 0)
        self.typed = QLineEdit()
        self.typed.setPlaceholderText('T-S 13J1.1')
        self.typed.setAccessibleName(tr('Shelfmark'))
        self.typed.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        self.typed.returnPressed.connect(self._add_typed)
        self.add = button(tr('Add'), self._add_typed)
        self.shelf = ShelfPickButton(self, lambda chosen: self.take(chosen.get('sys_id') or '', chosen.get('shelfmark') or ''),
                                     start=lambda: self.typed.text().strip() or (self.places[-1].sys_id if self.places else None),
                                     text=tr('Pick from the shelf'),
                                     act_label=tr('Add'))
        adding = QWidget()
        row = QHBoxLayout(adding)
        row.setContentsMargins(0, 0, 0, 0)
        row.addWidget(self.typed, 1)
        row.addWidget(self.add)
        row.addWidget(self.shelf)
        self.recent = self._recent()
        self.title = QLineEdit(post.title if post else '')
        self.title.setMaxLength(max(300, len(post.title) if post else 0))      # a longer one is not cut
        self.title.setAccessibleName(tr('Title'))
        self.asked = bold('')
        self.asked.setWordWrap(True)
        self.text = QPlainTextEdit(post.text if post else text)
        self.text.setTabChangesFocus(True)
        self.text.setMinimumHeight(6 * self.text.fontMetrics().lineSpacing() + 14)
        self.anonymous = QCheckBox(tr('Without my name'))
        self.anonymous.setChecked(bool(post and post.anonymous))
        self.send = main_button(tr('Save') if post else tr('Post it'), self._send)
        self._before = self._now()
        self.form = column(
            self.choices,
            column(bold(tr('Which manuscript?')), holder, adding, self.recent, gap=6),
            column(bold(tr('Title')), self.title,
                   None if post else QuietLabel(tr('The shelfmark is put before it by itself.')), gap=4),
            (column(self.asked, (self.text, 1), gap=4), 1),
            gap=14, margins=(0, 0, 8, 0))
        layout = QVBoxLayout(self)
        layout.setSpacing(10)
        layout.addWidget(scrolled(self.form), 1)
        # Its ends stand under the form's, which keeps room for its scroll bar
        layout.addWidget(column(_foot(self.cancel, self.send, before=(self.anonymous,)), margins=(0, 0, 8, 0)))
        self._ask()
        self._draw_manuscripts()
        (self.title if self.places else self.typed).setFocus()

    def _now(self) -> tuple:
        return (self.title.text().strip(), self.text.toPlainText().strip(), self.choices.chosen(), tuple(self.places),
                self.anonymous.isChecked())

    def written(self) -> bool:
        return self._now() != self._before if self.post else any(self._now()[:2])

    def _ask(self) -> None:
        kind = self.choices.chosen()
        self.asked.setText(tr(next(question for key, _what, question in POST_KINDS if key == kind)))
        self.text.setAccessibleName(self.asked.text())

    # - the manuscripts -
    def _recent(self) -> QWidget:
        """The manuscripts opened last, a press each."""
        from desktop.browse_bars import recent_entries
        found = recent_entries(self.window_, lambda sys_id: not CORPUS_SYS_ID_RE.fullmatch(str(sys_id))) \
            if getattr(self.window_, 'lists_mgr', None) else []
        chips = [button(f'{LTR}{shelfmark_of(self.window_, Place(str(sys_id)))}\u2069', lambda one=str(sys_id): self.take(one))
                 for _label, sys_id, _item in found[:RECENT_SHOWN]]
        box = line(QuietLabel(tr('Opened recently:'), whole=True), *chips)
        box.setProperty('offers', bool(chips))
        return box

    def take(self, sys_id: str, shelfmark: str = '', typed: Optional[str] = None) -> None:
        """Add a manuscript, once. *typed*: what it was looked up by; what was typed since is left there."""
        if not CORPUS_SYS_ID_RE.fullmatch(sys_id):
            return
        if any(place.sys_id == sys_id for place in self.places):
            return actions.say(self, tr('It is already here.'))
        self.places.append(place_of(self.window_, sys_id, shelfmark=shelfmark))
        if typed in (None, self.typed.text().strip()):
            self.typed.clear()
        self._draw_manuscripts()

    def _add_typed(self) -> None:
        typed, manager = self.typed.text().strip(), getattr(self.window_, 'meta_mgr', None)
        if not typed:
            return
        if CORPUS_SYS_ID_RE.fullmatch(typed):
            return self.take(typed)

        def came(found: Any) -> None:
            if not isinstance(found, dict):
                return actions.say(self, tr('Could not look it up. Try again.'))
            if found.get('sys_id'):
                return self.take(str(found['sys_id']), found.get('selected_shelfmark') or '', typed)
            if not found.get('options'):
                return actions.say(self, tr('No manuscript with this shelfmark was found.'))
            chosen = pick_shelfmark_option(self, found['options'])
            if chosen:
                self.take(str(chosen.get('sys_id') or ''), chosen.get('shelfmark') or '', typed)
        # The post waits for it, or it would be sent without the manuscript
        actions.run(self, lambda: manager.resolve_system_by_shelfmark(typed), came, (self.add, self.send))

    def _draw_manuscripts(self) -> None:
        emptied(self.manuscripts)
        self.recent.setVisible(not self.places and bool(self.recent.property('offers')))
        for place in self.places:
            self.manuscripts.addWidget(self._manuscript(place))

    def _manuscript(self, place: Place) -> QWidget:
        """One manuscript: its picture, its shelfmark, and which image of it."""
        images = QComboBox()
        images.setAccessibleName(tr('Image number'))
        images.activated.connect(lambda _n: self._set_page(place, images.currentData()))
        volume = f'{tr("Volume")} {place.volume_number}' if place.volume else ''
        box = QWidget()
        row = QHBoxLayout(box)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(8)
        row.addWidget(_Tile(place, self.pictures))
        name = at_start(bold(f'{LTR}{shelfmark_of(self.window_, place)}\u2069'))
        row.addWidget(column(name, QuietLabel(volume, whole=True), gap=0) if volume else name, 1)
        row.addWidget(images)
        self._fill_images(images, place)        # once it has its place: made visible before, it is a window for a moment
        row.addWidget(button(tr('Remove'), lambda: self._remove(place), 'close'))
        self._count_images(images, place)
        return box

    def _fill_images(self, images: QComboBox, place: Place) -> None:
        total = max(self.totals.get((place.sys_id, place.volume), 0), place.page or 0)
        images.clear()
        images.addItem(tr('The whole manuscript'), None)
        for n in range(1, total + 1):
            images.addItem(f'{tr("Image")} {n}', n)
        images.setCurrentIndex(place.page or 0)
        images.setVisible(total > 1)

    def _count_images(self, images: QComboBox, place: Place) -> None:
        """How many images the manuscript, or this volume of it, has; asked once."""
        key = (place.sys_id, place.volume)
        if key in self.totals or not place.sys_id:
            return
        meta, searcher = getattr(self.window_, 'meta_mgr', None), getattr(self.window_, 'searcher', None)

        def came(total: Any) -> None:
            if not isinstance(total, int) or not total:
                return                  # not known now: asked for again when the manuscripts are next drawn
            self.totals[key] = total
            if not sip.isdeleted(images) and place in self.places:
                self._fill_images(images, place)
        actions.run(self, lambda: images_of(place, meta, searcher), came)

    def _set_page(self, place: Place, page: Optional[int]) -> None:
        self.places = [replace(p, page=page) if p is place else p for p in self.places]
        self._draw_manuscripts()

    def _remove(self, place: Place) -> None:
        self.places = [p for p in self.places if p is not place]
        self._draw_manuscripts()

    # - sending it -
    def _send(self) -> None:
        text, kind, post, anonymous = self.text.toPlainText().strip(), self.choices.chosen(), self.post, self.anonymous.isChecked()
        if not self.title.text().strip() or not text:
            return actions.say(self, tr('Please fill in title and description'))
        title = ' '.join(self.title.text().split()) if post else with_shelfmark(self.title.text(), self.places)
        # An image chosen here needs its volume where there are several, and none named is the first
        there = post.places if post else ()
        shelfmarks = store.place_entries(replace(p, volume=volume_of(p.sys_id, p.volume)) if p.page and p not in there else p
                                         for p in self.places)

        def save(client_of: Callable, user: str) -> dict:
            if post:
                return store.update_post(client_of, post.id, store.changed(post, {
                    'title': title, 'content': text, 'type': kind, 'shelfmarks': shelfmarks, 'is_anonymous': anonymous}))
            return store.create_post(client_of, user, title, text, kind, shelfmarks, anonymous)

        def came(result: dict) -> None:
            self.done(QDialog.DialogCode.Accepted)
            made = post.id if post else (result.get('row') or {}).get('id')
            self.window_.statusBar().showMessage(tr('Saved') if post else tr('Posted'), 5000)
            _show(self.window_, made)
        self._write(tr('Please login to share a discovery.'), save, came, self.form, self.anonymous)


def _show(window: Any, post_id: Optional[int] = None) -> None:
    """Bring the Community tab up to date, and show *post_id* on it."""
    tab = getattr(window, 'community_tab', None)
    if not hasattr(tab, 'updated'):
        return
    if post_id:
        tab.show_view('all')
        window._set_active_tab(tab)
    tab.updated(('post', post_id) if post_id else None)


def share(window: Any, kind: str, parent: Optional[QWidget] = None, places: Iterable[Place] = (), text: str = '',
          post: Optional[Post] = None) -> None:
    """Open the form for a new post of *kind*, or on *post* for its author."""
    if actions.signed_in(parent or window, window.corrections_client, tr('Please login to share a discovery.')):
        ShareWindow(window, kind, parent, places, text, post).open()


__all__ = ['CommentWindow', 'ShareWindow', 'comment_or_ask', 'main_window_of', 'place_of', 'share']
