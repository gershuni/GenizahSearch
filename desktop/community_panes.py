# -*- coding: utf-8 -*-
"""The Community tab's reading pane: one post with its answers, one corrected manuscript, one join, one puzzle
or one note, each beside its picture, with everything that can be done to it in sight.

Each pane is made by ``pane_for(tab, item)``; ``tab`` (desktop/community_tab.py) opens manuscripts, saves
through desktop/community_actions.py and shows the list anew. Tests: tests/test_community_tab_qt.py.
"""
from __future__ import annotations

from dataclasses import replace
from html import escape
from typing import Any, Callable, Optional

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QCheckBox, QGridLayout, QHBoxLayout, QPlainTextEdit, QSplitter, QVBoxLayout, QWidget

from desktop import community_actions as actions
from desktop.browse_bars import Group, QuietLabel, line
from desktop.community_parts import (
    KindLabel, ManuscriptPicture, PictureView, Title, Words, at_start, author_name, bold, button, byline, column, emptied, lang,
    main_button, marked_line, scrolled, shelfmark_of, text_html, tones, whole_side)
from desktop.community_pictures import PANE, Pictures
from desktop.community_refresh import account_of
from genizah_core import get_logger, tr
from shared import community_store as store
from shared import community_words as words
from shared.community import POSTS, QUESTION, CorrectedManuscript, JoinGroup, Note, Place, Post, Puzzle, compared
from shared.text_changes import Fold, folded, sides

logger = get_logger(__name__)

#: The text's and the picture's widths when a pane opens, and a join's tiles in a row.
TEXT_AND_PICTURE = (470, 340)
TILES = 3


# --- the frame of a pane ---------------------------------------------------------------------------

def _head(kind: str, by: str, name: str, acts: tuple = (), admin: tuple = (), offset: float = 4.0) -> QWidget:
    """What it is, whose and since when; what it is called; and what can be done, an admin's at the far end."""
    tools = line(Group(*acts, gap=4), after=(Group(*admin, gap=4),) if admin else ()) if acts or admin else None
    return column(line(Group(KindLabel(kind), QuietLabel(by, whole=True), gap=8)), Title(name, offset), tools, gap=3)


def _pane(*parts: Any) -> QWidget:
    return column(*parts, margins=(12, 4, 4, 4))


def _beside(text: QWidget, picture: Optional[QWidget], sizes: tuple = TEXT_AND_PICTURE) -> QWidget:
    if picture is None:
        return text
    split = QSplitter(Qt.Orientation.Horizontal)
    split.setChildrenCollapsible(False)
    split.addWidget(text)
    split.addWidget(picture)
    split.setSizes(list(sizes))
    split.setStretchFactor(0, 1)
    split.setStretchFactor(1, 1)
    return split


def _text_side(*parts: Any) -> QWidget:
    # Right to left, a splitter's handle covers a pixel of what is beside it
    return column(*parts, margins=(2, 0, 8, 0))


def _written(tab: Any, text: str, offset: float = 0.5) -> Words:
    return Words(lambda: text_html(tab.window_, text), words.direction(text) == 'rtl', offset, on_link=tab.open_link)


def _by(tab: Any, item: Any, *more: str, anonymous: bool = False) -> str:
    author = item.author
    if _mine(tab, item) and not author.name:
        author = replace(author, name=tab.account.name)     # the reader's own waiting rows are read without names
    return byline(author_name(author, anonymous), author.affiliation if not anonymous else '',
                  words.day(item.created_at, lang(), long=True), *more)


def _copy_link(tab: Any, url: str) -> QWidget:
    return button(tr('Copy link'), lambda: tab.copy(f'{words.SITE}{url}', tr('Link copied')), 'link')


def _mine(tab: Any, item: Any) -> bool:
    return bool(tab.account.id) and item.author.id == tab.account.id


def _delete_all(tab: Any, table: str, ids: Any) -> None:
    """Delete several rows shown as one item. Where only some went, the tab is read again all the same: what it
    shows is no longer there."""
    def work(client_of: Callable, _user: str) -> dict:
        results = [store.delete_row(client_of, table, one) for one in ids]
        lost = [result for result in results if 'error' in result]
        return lost[0] if len(lost) == len(results) else {'success': True, 'lost': bool(lost)}

    def came(result: dict) -> None:
        tab.refresh()
        if result['lost']:
            actions.say(tab, tr('It could not be saved. Try again later.'))
    tab.write(tr('Please login first'), work, came)


# --- a post ----------------------------------------------------------------------------------------

class PostPane(QWidget):
    """A post, the answers to it, and the box to write one."""

    def __init__(self, tab: Any, post: Post):
        super().__init__()
        self.tab, self.post = tab, post
        self.question = post.kind == QUESTION
        mine, admin = _mine(tab, post), tab.account.admin
        self.helpful = button(tr('Helpful'), self._vote, 'thumb_up', checked=False)
        self._show_votes(post.helpful, False)
        acts = [self.helpful, _copy_link(tab, post.url), button(tr('How to cite'), self._cite, 'format_quote')]
        if mine:
            acts.append(button(tr('Edit'), lambda: tab.edit_post(post), 'edit'))
        if self.question and (mine or admin):
            self.answered = button(tr('Mark as answered') if post.open_question else tr('Open it again'), lambda: self._save(
                lambda client_of, _user: store.set_answered(client_of, post.id, post.open_question), self.answered), 'check_circle')
            acts.append(self.answered)
        if mine or admin:
            acts.append(button(tr('Delete'), self._delete, 'delete'))
        for_admin = []
        if admin:
            self.pin = button(tr('Unpin') if post.pinned else tr('Pin'), lambda: self._save(
                lambda client_of, _user: store.set_pinned(client_of, post.id, not post.pinned), self.pin), 'push_pin')
            for_admin = [self.pin, button(tr('Hide'), self._hide, 'visibility_off')]
        head = _head(words.kind_word(post, tr), _by(tab, post, anonymous=post.anonymous),
                     post.title or tr(words.KIND_WORDS[post.kind]), tuple(acts), tuple(for_admin))
        self.cite = self._citation()
        self.answers = QVBoxLayout()
        self.answers.setSpacing(8)
        inner = column(_written(tab, post.text), gap=12, margins=(0, 0, 8, 0))
        inner.layout().addLayout(self.answers)
        inner.layout().addStretch(1)
        picture = ManuscriptPicture(tab.window_, tab.pictures, post.places, tab.open_place) if post.places else None
        self.picture = picture
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(_pane(head, self.cite, (_beside(_text_side((scrolled(inner), 1), self._box()), picture), 1)))
        self.load()

    # - what is done to it -
    def _save(self, work: Callable, pressed: Optional[QWidget] = None) -> None:
        self.tab.write(tr('Please login first'), work, lambda _result: self.tab.refresh(), pressed)

    def _delete(self) -> None:
        if actions.ask(self.tab, tr('Delete this post?'), tr('Delete')):
            self._save(lambda client_of, _user: store.delete_row(client_of, 'discoveries', self.post.id))

    def _hide(self) -> None:
        if actions.ask(self.tab, tr('Hide this post?'), tr('Hide'),
                       tr('No one will see it, and it cannot be shown again from here.')):
            self._save(lambda client_of, _user: store.hide_post(client_of, self.post.id))

    def _citation(self) -> QWidget:
        text = words.citation(self.post, tr, lang())
        said = Words(lambda: escape(text), words.direction(self.post.title) == 'rtl', 0.0)
        box = column(said, line(Group(button(tr('Copy'), lambda: self.tab.copy(text, tr('Copied')), 'content_copy'))), gap=2)
        box.setVisible(False)
        return box

    def _cite(self) -> None:
        self.cite.setVisible(self.cite.isHidden())

    # - helpful -
    def _show_votes(self, count: int, on: bool) -> None:
        self.helpful.setText(tr('Helpful') + (f' ({count})' if count else ''))
        self.helpful.setChecked(on)

    def _vote(self) -> None:
        # The press turned it on or off; it shows the vote the server keeps once that is known
        self.helpful.setChecked(not self.helpful.isChecked())

        def came(result: dict) -> None:
            self.post = replace(self.post, helpful=result['upvotes'])
            if self.tab.reading(self):
                self._show_votes(result['upvotes'], result['vote'] == 1)
            self.tab.voted(self, self.post)
        self.tab.write(tr('Please login to vote'),
                       lambda client_of, _user: store.cast_vote(client_of, self.post.id, 1), came, self.helpful)

    # - the answers -
    def load(self) -> None:
        """Read the answers and the reader's own vote."""
        client, post, user = self.tab.client, self.post, self.tab.account.id
        shown = self.tab.shown
        expected = post.replies or POSTS in {*shown.community.failed, *shown.stale}     # or how many is not known
        if not expected and not user:
            return self._show_answers([], set())
        if expected:
            self._say_in_answers(tr('Loading...'))

        def of_the_reader(ask: Callable[[], Any], otherwise: Any) -> Any:
            try:
                return ask()
            except Exception as e:          # the answers show all the same
                logger.info("the reader's own answers or vote could not be read: %s", e)
                return otherwise

        def read() -> tuple:
            db = client._get_client()
            rows = store.read_answers(db, post.id)
            own = of_the_reader(lambda: store.my_answer_ids(db, post.id), set()) if rows and user else set()
            vote = of_the_reader(lambda: store.my_vote(db, post.id, user), None) if user else None
            return rows, own, vote

        def came(answer: Any) -> None:
            if not isinstance(answer, tuple):
                if expected:
                    self._say_in_answers(tr('The answers could not be loaded.'), again=True)
                return
            rows, own, vote = answer
            self._show_answers(rows, own)
            if vote == 1 and self.post is post:             # not one from before the reader voted here
                self._show_votes(post.helpful, True)
        actions.run(self, read, came)

    def _say_in_answers(self, text: str, again: bool = False) -> None:
        emptied(self.answers).addWidget(line(QuietLabel(text), *([button(tr('Load again'), self.load, 'refresh')] if again else [])))

    def _show_answers(self, rows: list, own: set) -> None:
        emptied(self.answers)
        if rows:
            self.answers.addWidget(bold(words.answers_text(len(rows), self.question, tr), 1.0))
        for row in rows:
            person = row.get('profiles') or {}
            name = tr('Anonymous') if row.get('is_anonymous') else person.get('full_name') or person.get('username') or ''
            tools = ()
            if row.get('id') in own:
                tools = (Group(button(tr('Delete'), lambda i=row['id']: self._delete_answer(i), 'delete')),)
            said = [bold(name)] if name else []
            head = line(Group(*said, QuietLabel(words.day(row.get('created_at') or '', lang()), whole=True), gap=8), after=tools)
            self.answers.addWidget(column(head, _written(self.tab, row.get('content') or ''), gap=2))

    def _delete_answer(self, answer_id: int) -> None:
        if actions.ask(self.tab, tr('Delete this reply?'), tr('Delete')):
            self.tab.write(tr('Please login first'), lambda client_of, _user: store.delete_answer(client_of, answer_id),
                           lambda _result: (self.tab.say(tr('Reply deleted')), self.tab.refresh(self.post_key())))

    def post_key(self) -> tuple:
        return 'post', self.post.id

    # - writing one -
    def _box(self) -> QWidget:
        kept, self._draft = self.tab.draft(self.post.id), (self.tab.account.id, self.post.id)
        self.box = QPlainTextEdit(kept[0])
        self.box.setTabChangesFocus(True)
        self.box.setPlaceholderText(
            tr('Do you know this text, or read a word differently? Write it here.') if self.question
            else tr('Another copy, an edition, a correction: write it here.'))
        self.box.setAccessibleName(tr('Your answer') if self.question else tr('Your reply'))
        self.box.setFixedHeight(3 * self.box.fontMetrics().lineSpacing() + 14)
        self.anonymous = QCheckBox(tr('Without my name'))
        self.anonymous.setChecked(kept[1])
        self.box.textChanged.connect(self._keep_draft)
        self.anonymous.toggled.connect(lambda _on: self._keep_draft())
        self.send = main_button(tr('Post the answer') if self.question else tr('Post the reply'), self._post)
        self.send.setEnabled(self._draft not in self.tab.sending)
        return column(bold(tr('Do you know the answer?') if self.question else tr('Anything to add?')), self.box,
                      line(Group(self.anonymous), after=(Group(self.send),)), gap=5, margins=(0, 6, 0, 0))

    def _keep_draft(self) -> None:
        """What was typed stays when the pane is drawn again: a refresh, another item, a sign-in."""
        text = self.box.toPlainText()
        if text.strip():
            self.tab.drafts[self._draft] = (text, self.anonymous.isChecked())
        else:
            self.tab.drafts.pop(self._draft, None)

    def _post(self) -> None:
        typed, anonymous, post = self.box.toPlainText(), self.anonymous.isChecked(), self.post
        text = typed.strip()
        if not text:
            return self.tab.say(tr('Write something first.'))
        if len(text) > store.ANSWER_MAX_CHARS:
            return actions.say(self.tab, tr('Up to {n} letters can be sent.').format(n=store.ANSWER_MAX_CHARS))
        need = tr('Please login to add a comment')
        if not actions.signed_in(self.tab, self.tab.client, need):
            return
        # The pane can be drawn again before the answer comes, with the words still in it: they are not sent twice
        sent = account_of(self.tab.client).id, post.id
        self.tab.sending.add(sent)

        def now() -> Optional[PostPane]:
            pane = self.tab._pane
            return pane if isinstance(pane, PostPane) and pane.post.id == post.id else None

        def ended() -> None:
            self.tab.sending.discard(sent)
            if now():
                now().send.setEnabled(True)

        def came(_result: dict) -> None:
            # What was typed since stays. The sign-in may have been asked for by this very answer
            for key in {self._draft, (self.tab.account.id, post.id)}:
                if self.tab.drafts.get(key, ('',))[0] == typed:
                    del self.tab.drafts[key]
            if now() and now().box.toPlainText() == typed:
                now().box.clear()
            self.tab.say(tr('Reply posted'))
            self.tab.refresh(('post', post.id))
        self.tab.write(need, lambda client_of, user: store.create_answer(client_of, post.id, user, text, anonymous), came,
                       self.send, tr('Could not post the reply. Try again later.'), ended)


# --- a corrected manuscript ------------------------------------------------------------------------

STATUS_WORDS = {'draft': 'Draft', 'pending': 'waiting for review', 'under_review': 'under review', 'approved': 'approved',
                'rejected': 'not accepted', 'merged': 'merged'}


class CorrectionPane(QWidget):
    """What one reader corrected in one manuscript: a page at a time, in one text or as two side by side."""

    def __init__(self, tab: Any, manuscript: CorrectedManuscript):
        super().__init__()
        self.tab, self.manuscript = tab, manuscript
        self.page = manuscript.pages[0]
        self.open_folds: set = set()
        mine = _mine(tab, manuscript)
        acts = [_copy_link(tab, manuscript.url)] if manuscript.status == 'approved' else []
        # The server lets a reader delete their own only while it is a draft (supabase_setup.sql)
        if tab.account.admin or mine and manuscript.status == 'draft':
            acts.append(button(tr('Delete'), self._delete, 'delete'))
        status = tr(STATUS_WORDS.get(manuscript.status, manuscript.status)) if mine else ''
        head = column(line(Group(KindLabel(tr('Corrected reading')), QuietLabel(_by(tab, manuscript, status), whole=True), gap=8),
                           after=(Group(*acts, gap=4),)),
                      Title(shelfmark_of(tab.window_, manuscript.place)), gap=3)
        reason = _written(tab, manuscript.reason) if mine and manuscript.reason else None
        self.pages = [button(self._image(page.place), lambda p=page: self.show_page(p), checked=page is self.page)
                      for page in manuscript.pages] if len(manuscript.pages) > 1 else []
        self.count = QuietLabel('', whole=True)
        self.tick = QCheckBox(tr('Mark the changes'))
        self.tick.toggled.connect(lambda _on: self._draw())
        self.in_one = button(tr('In one text'), lambda: self.show_view(False), checked=True)
        self.both = button(tr('Side by side'), lambda: self.show_view(True), checked=False)
        bar = line(*([Group(*self.pages, gap=4)] if self.pages else []), self.count,
                   after=(Group(self.tick, self.in_one, self.both, gap=4),))
        self.holder = QVBoxLayout()
        shown = QWidget()
        shown.setLayout(self.holder)
        self.holder.setContentsMargins(0, 0, 0, 0)
        self.picture = ManuscriptPicture(tab.window_, tab.pictures, (self.page.place,), tab.open_place)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(_pane(head, reason, (_beside(_text_side(bar, (shown, 1)), self.picture, (500, 330)), 1)))
        self.show_page(self.page)

    @staticmethod
    def _image(place: Place) -> str:
        return words.image_name(place, tr) if place.volume else f'{tr("Image")} {place.page or 1}'

    def show_page(self, page: Any) -> None:
        self.page, self.open_folds = page, set()
        for made, one in zip(self.pages, self.manuscript.pages):
            made.setChecked(one is page)
        comparison = compared(page.original, page.corrected)
        self.count.setText(tr('Only the line breaks changed') if comparison.same_words
                           else tr('Most of the page read anew') if comparison.rewritten
                           else tr('1 place changed') if len(comparison.changes) == 1
                           else tr('{n} places changed').format(n=len(comparison.changes)))
        # A page read anew opens on its two texts, and marks would cover them
        self.tick.blockSignals(True)
        self.tick.setChecked(not comparison.rewritten)
        self.tick.blockSignals(False)
        self.picture.show_place(page.place)
        self.show_view(comparison.rewritten or comparison.same_words)

    def show_view(self, both: bool) -> None:
        self.in_one.setChecked(not both)
        self.both.setChecked(both)
        self._draw()

    def _draw(self) -> None:
        both, page = self.both.isChecked(), self.page
        self.tick.setVisible(both and bool(compared(page.original, page.corrected).changes))
        right = words.direction(page.corrected or page.original) == 'rtl'
        if both:
            inner = QWidget()
            row = QHBoxLayout(inner)
            row.setContentsMargins(8, 0, 8, 0)
            row.setSpacing(14)
            for name, pieces in zip((tr('Automatic reading'), tr('Corrected reading')), sides(page.original, page.corrected)):
                reading = Words(lambda p=pieces: whole_side(p, self.tick.isChecked()), right, 2.0, 1.4)
                row.addWidget(column(bold(name), reading, (QWidget(), 1), gap=2), 1)
        else:
            self.text = Words(self._in_one, right, 2.5, 1.5, on_link=self._unfold)
            inner = column(self.text, (QWidget(), 1), margins=(8, 0, 8, 0))
        emptied(self.holder).addWidget(scrolled(inner))

    def _in_one(self) -> str:
        out = []
        for n, item in enumerate(folded(compared(self.page.original, self.page.corrected).lines)):
            if not isinstance(item, Fold):
                out.append(f'<div>{marked_line(item)}</div>')
            elif n in self.open_folds:
                out.extend(f'<div>{marked_line(row)}</div>' for row in item.lines)
            else:
                count = tr('{n} lines without a change').format(n=len(item.lines))
                out.append(f'<div><a href="fold:{n}" style="color:{tones().muted_text};font-size:small">{escape(count)} ▾</a></div>')
        return ''.join(out)

    def _unfold(self, href: str) -> None:
        if href.startswith('fold:'):
            self.open_folds.add(int(href[5:]))
            self.text.redraw()

    def _delete(self) -> None:
        manuscript = self.manuscript
        if actions.ask(self.tab, tr('Delete this correction?'), tr('Delete'),
                       tr('The corrected pages of this manuscript by this reader: {n}. This cannot be undone.').format(
                           n=len(manuscript.pages))):
            _delete_all(self.tab, 'corrections', manuscript.versions)


# --- a join, a puzzle, a note ----------------------------------------------------------------------

def join_pane(tab: Any, group: JoinGroup) -> QWidget:
    """Every fragment of a join, each with its picture."""
    names = [shelfmark_of(tab.window_, place) for place in group.places]
    acts = [button(tr('Open all in the Reading Desk'), lambda: tab.open_desk(group.places), 'tool:shelf'),
            button(tr('Copy the shelfmarks'), lambda: tab.copy(' + '.join(names), tr('Copied')), 'content_copy')]

    def delete() -> None:
        if actions.ask(tab, tr('Delete this join?'), tr('Delete'),
                       tr('The joins shown together here: {n}. This cannot be undone.').format(n=len(group.joins))):
            _delete_all(tab, 'fragment_joins', [join.id for join in group.joins])
    if _mine(tab, group) or tab.account.admin:
        acts.append(button(tr('Delete'), delete, 'delete'))
    tiles = QWidget()
    grid = QGridLayout(tiles)
    grid.setContentsMargins(0, 0, 0, 0)
    grid.setSpacing(10)
    across = min(TILES, len(group.places))
    for n, place in enumerate(group.places):
        tile = ManuscriptPicture(tab.window_, tab.pictures, (place,), tab.open_place, view_place=tab.view_place, least=120)
        tile.setMinimumHeight(240)
        grid.addWidget(tile, n // across, n % across)
    head = _head(tr(words.JOIN_WORDS.get(group.kind, 'Possible join')), _by(tab, group), ' + '.join(names), tuple(acts), offset=3.0)
    return _pane(head, *(_written(tab, note) for note in group.notes), (scrolled(tiles), 1))


class PuzzlePicture(PictureView):
    """A published puzzle, as it was laid."""

    def __init__(self, pictures: Pictures, url: str):
        super().__init__()
        self._pictures, self._url = pictures, url
        pictures.ready.connect(self._came)
        self._draw()

    def _came(self, key: tuple) -> None:
        if key == Pictures.key(self._url, PANE):
            self._draw()

    def _draw(self) -> None:
        picture = self._pictures.get(self._url, PANE)
        self.show_picture(picture.pixmap if picture else None, tr('Loading...') if picture is None else tr('No image'))


def puzzle_pane(tab: Any, puzzle: Puzzle) -> QWidget:
    acts = [button(tr('Open a copy in the Fragment Puzzle'), lambda: tab.open_puzzle(puzzle), 'tool:puzzle')]
    if puzzle.shelfmarks:
        acts.append(button(tr('Copy the shelfmarks'), lambda: tab.copy(' + '.join(puzzle.shelfmarks), tr('Copied')), 'content_copy'))

    def hide() -> None:
        if actions.ask(tab, tr('Hide this puzzle?'), tr('Hide'), tr('It will no longer be shown on the Community page.')):
            tab.write(tr('Please login first'), lambda client_of, _user: store.hide_puzzle(client_of, puzzle.id),
                      lambda _result: tab.refresh())
    admin = (button(tr('Hide'), hide, 'visibility_off'),) if tab.account.admin else ()
    marks = ' + '.join(puzzle.shelfmarks)
    head = _head(tr('Puzzle'), _by(tab, puzzle), puzzle.title or marks or tr('Puzzle'), tuple(acts), admin)
    return _pane(head, at_start(QuietLabel(f'\u2066{marks}\u2069')) if marks and puzzle.title not in ('', marks) else None,
                 _written(tab, puzzle.notes) if puzzle.notes else None,
                 (PuzzlePicture(tab.pictures, puzzle.thumbnail), 1))


def note_pane(tab: Any, note: Note) -> QWidget:
    def delete() -> None:
        if actions.ask(tab, tr('Delete this note?'), tr('Delete')):
            tab.write(tr('Please login first'), lambda client_of, _user: store.delete_row(client_of, 'comments', note.id),
                      lambda _result: tab.refresh())
    acts = (button(tr('Delete'), delete, 'delete'),) if _mine(tab, note) or tab.account.admin else ()
    name = shelfmark_of(tab.window_, note.place)
    head = _head(tr('Note'), _by(tab, note, '' if note.public else tr('only you see it')), name, acts)
    text = scrolled(column(_written(tab, note.text), (QWidget(), 1), margins=(0, 0, 8, 0)))
    picture = ManuscriptPicture(tab.window_, tab.pictures, (note.place,), tab.open_place) if note.place.sys_id else None
    return _pane(head, (_beside(_text_side((text, 1)), picture), 1))


def pane_for(tab: Any, item: Any) -> QWidget:
    if isinstance(item, Post):
        return PostPane(tab, item)
    if isinstance(item, CorrectedManuscript):
        return CorrectionPane(tab, item)
    return {JoinGroup: join_pane, Puzzle: puzzle_pane, Note: note_pane}[type(item)](tab, item)


__all__ = ['CorrectionPane', 'PostPane', 'STATUS_WORDS', 'join_pane', 'note_pane', 'pane_for', 'puzzle_pane']
