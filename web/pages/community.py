# -*- coding: utf-8 -*-
"""The Community page's front: what readers found, asked, joined, corrected and noted.

``/discoveries`` opens on All: the open question first, then the newest of each kind in a panel of its own;
each tab lists one kind in full and is in the address (``?show=corrections``), so it can be linked. A
signed-in reader also has Mine: what is new for them (web/community_notices.py), and what they added.

All else drawn here comes from ``web.community_feed`` and is the same for every visitor; the ``*_html``
functions turn one item into one row. Admins get a button beside each row of the full lists that takes the
item off. The other pages: community_post.py (a post; a correction) and community_share.py (the form).
Tests: tests/test_community_post.py, tests/render_smoke/test_user_menu.py (Mine).
"""
from __future__ import annotations

import asyncio
import logging
from html import escape
from typing import Callable, Iterable, Optional

from nicegui import background_tasks, ui

from web import community_feed as feed
from web import community_notices as notices
from web.auth_state import GlobalAuthState
from web.bounded_io import bounded_io_bound
from web.client_guard import client_gone
from web.community_feed import CORRECTIONS, JOINS, NOTES, POSTS, Community, CorrectedManuscript, JoinGroup, Note, Post, Puzzle
from web.components.changed_words import brief_html
from web.components.community_news import heading, notices_html, reader_news
from web.components.typography import h1, h2
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.pages.community_parts import (
    JOIN_WORDS, KIND_WORDS, answers_text, byline_html, confirm, day, direction, image_name, name_html, picture_html,
    plain, shelfmark_html, text_html, write_failed)
from web.supabase_client import delete_comment, delete_correction, delete_fragment_join, hide_published_join
from web.tool_icons import tool_icon
from web.translations import tr
from web.verbatim import ATTR as VERBATIM

logger = logging.getLogger(__name__)

ALL, FINDINGS, QUESTIONS, MINE = 'all', 'findings', 'questions', 'mine'
#: The rows of each kind on the All tab.
SHOWN = {FINDINGS: 5, NOTES: 3, JOINS: 2, CORRECTIONS: 4}
#: How long the page waits for its data before it says the data did not come.
WAIT_SECONDS = 10
#: The data is read once for all; the few places keep the visitors who wait for it off the shared workers.
READS = asyncio.Semaphore(3)
#: The fragments of a join shown as a strip of pictures.
STRIP = 6


async def community_now() -> Optional[Community]:
    """The community, or None when it did not come."""
    try:
        return await asyncio.wait_for(bounded_io_bound(READS, feed.load), WAIT_SECONDS)
    except Exception as e:
        logger.warning('Community could not be read: %s', str(e) or type(e).__name__)
        return None


async def one_now(find: Callable, item_id: int) -> tuple:
    """(what *find* gives for this id, whether it could be read): a post that did not come is not a
    post that is gone."""
    try:
        return await asyncio.wait_for(bounded_io_bound(READS, find, item_id), WAIT_SECONDS), True
    except Exception as e:
        logger.warning('Community: %s could not be read: %s', item_id, str(e) or type(e).__name__)
        return None, False


# --- one item, as a row ----------------------------------------------------------------------------

def _heading_html(post: Post, tag: str = 'h3') -> str:
    return (f'<{tag} class="cm-title" dir="{direction(post.title)}"><a href="{post.url}">'
            f'{escape(post.title or tr(KIND_WORDS[post.kind]))}</a></{tag}>')


def post_html(post: Post) -> str:
    picture = picture_html(post.places[0]) if post.places else ''
    text = plain(post.text)
    kind = tr('Open question') if post.open_question else tr(KIND_WORDS[post.kind])
    return (f'<article class="cm-row cm-post">'
            + (f'<a class="cm-frame" href="{post.url}" tabindex="-1" aria-hidden="true">{picture}</a>' if picture else '')
            + f'<div class="cm-body">{_heading_html(post)}'
              f'<p class="cm-lead" dir="{direction(text)}">{escape(text)}</p>'
            + byline_html(f'<span class="cm-kind">{escape(kind)}</span>', name_html(post.author, post.anonymous),
                          day(post.created_at),
                          escape(answers_text(post.replies, post.kind == feed.QUESTION)) if post.replies else '')
            + '</div></article>')


def note_html(note: Note) -> str:
    image = f' <span class="cm-soft">{escape(image_name(note.place))}</span>' if note.place.page else ''
    return (f'<article class="cm-row cm-note"><div class="cm-line">{shelfmark_html(note.place)}{image}</div>'
            f'<div class="cm-lead cm-whole">{text_html(note.text)}</div>'
            + byline_html(name_html(note.author), day(note.created_at)) + '</article>')


def correction_html(manuscript: CorrectedManuscript) -> str:
    """One manuscript one reader corrected: its first change, and in how many places in all."""
    compared = [feed.compared(page.original, page.corrected) for page in manuscript.pages]
    first = next((c for c in compared if c.changes and not c.rewritten), compared[0])
    places = [page.place for page in manuscript.pages if page.place.page]
    images = ''
    if len(places) == 1 or any(place.volume for place in places):
        images = f' <span class="cm-soft">{escape("; ".join(map(image_name, places)))}</span>'
    elif places:
        numbers = ', '.join(str(place.page) for place in places)
        images = f' <span class="cm-soft">{escape(tr("images"))} <bdi dir="ltr">{numbers}</bdi></span>'
    return (f'<article class="cm-row cm-correction"><div class="cm-line">{shelfmark_html(manuscript.place)}{images}</div>'
            f'<a class="cm-change" href="{manuscript.url}">{brief_html(first, sum(len(c.changes) for c in compared))}</a>'
            + byline_html(name_html(manuscript.author), day(manuscript.created_at),
                          f'<a href="{manuscript.url}">{escape(tr("See the changes"))}</a>') + '</article>')


def join_html(group: JoinGroup) -> str:
    places = group.places
    strip = ''.join(f'<a href="{escape(place.browse_url)}" tabindex="-1" aria-hidden="true">{picture_html(place, width=300)}</a>'
                    for place in places[:STRIP] if place.browse_url)
    plus = ' <span class="cm-soft">+</span> '
    names = f'<bdi dir="ltr">{plus.join(map(shelfmark_html, places))}</bdi>'
    notes = ''.join(f'<div class="cm-lead cm-whole">{text_html(note)}</div>' for note in group.notes)
    return (f'<article class="cm-row cm-join"><div class="cm-strip is-{group.kind}" dir="ltr">{strip}</div>'
            f'<div class="cm-names">{names}</div>{notes}'
            + byline_html(escape(tr(JOIN_WORDS.get(group.kind, 'Possible join'))), name_html(group.author),
                          day(group.created_at)) + '</article>')


def puzzle_html(puzzle: Puzzle) -> str:
    url = f'/puzzle?doc={escape(puzzle.id)}'
    picture = (f'<a class="cm-laid" href="{url}" tabindex="-1" aria-hidden="true"><img class="cm-picture" '
               f'src="{escape(puzzle.thumbnail)}" alt="" loading="lazy" decoding="async"></a>' if puzzle.thumbnail else '')
    title = puzzle.title or ' + '.join(puzzle.shelfmarks)
    marks = f'<bdi class="cm-soft" dir="ltr" {VERBATIM}>{escape(" + ".join(puzzle.shelfmarks))}</bdi>' if puzzle.shelfmarks else ''
    return (f'<article class="cm-row cm-join">{picture}'
            f'<h3 class="cm-title" dir="{direction(title)}"><a href="{url}">{escape(title)}</a></h3>'
            f'<div class="cm-names">{marks}</div>'
            + (f'<div class="cm-lead cm-whole">{text_html(puzzle.notes)}</div>' if puzzle.notes else '')
            + byline_html(escape(tr('Puzzle')), name_html(puzzle.author), day(puzzle.created_at)) + '</article>')


def joined(community: Community) -> list:
    """Joins and puzzles together, newest first."""
    return sorted((*community.joins, *community.puzzles), key=lambda item: item.created_at, reverse=True)


# --- the page --------------------------------------------------------------------------------------

class _Front:
    """One visitor's front page."""

    def __init__(self, community: Community, show: str) -> None:
        self.community = community
        self.reader = GlobalAuthState.get_user_id()
        self.mine = community.of(self.reader)
        self.admin = GlobalAuthState.is_admin()
        self.show = show if show in {key for key, _label, _count in self.tabs()} else ALL

    def tabs(self) -> list[tuple]:
        c = self.community
        out = [(ALL, tr('All'), 0), (FINDINGS, tr('Findings'), len(c.findings)),
               (QUESTIONS, tr('Questions'), len(c.questions)), (JOINS, tr('Joins'), len(joined(c))),
               (CORRECTIONS, tr('Corrected readings'), c.corrected_pages), (NOTES, tr('Notes'), len(c.notes))]
        return out + ([(MINE, tr('Mine'), len(self.mine))] if self.reader else [])

    # The tabs are links, for a new window and for a search engine; a plain click changes the page in place.
    def _go(self, element: ui.element, key: str) -> None:
        element.props(f'href="{address(key)}"').on('click', lambda: self.open(key), js_handler=(
            '(e) => { if (e.ctrlKey || e.metaKey || e.shiftKey) return; e.preventDefault(); emit(); }'))

    def draw(self) -> None:
        with ui.element('nav').classes('cm-tabs').props(f'aria-label="{tr("Community")}"'):
            self.links = {}
            for key, label, count in self.tabs():
                with ui.element('a').classes('cm-tab').props(f'data-testid="community-tab-{key}"') as link:
                    ui.label(label)
                    if count:
                        ui.label(str(count)).classes('cm-tab-count')
                self._go(link, key)
                self.links[key] = link
        self.body = ui.element('div').classes('cm-main')
        self._fill()

    def open(self, key: str) -> None:
        self.show = key
        self._fill()
        ui.run_javascript(f'history.replaceState(history.state, "", "{address(key)}"); window.scrollTo(0, 0);')

    def _fill(self) -> None:
        for key, link in self.links.items():
            on = key == self.show
            link.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            link.props('aria-current=page' if on else '', remove='' if on else 'aria-current')
        self.body.clear()
        with self.body:
            if self.show == ALL:
                self._all()
            elif self.show == MINE:
                self._mine()
            else:
                with ui.element('div').classes('cm-single'):
                    self._list(self.show, self.community)

    # - all -
    def _all(self) -> None:
        c = self.community
        if c.open_questions:
            _question(c.open_questions[0], more=len(c.open_questions) - 1)
        with ui.element('div').classes('cm-columns'):
            with ui.element('div').classes('cm-wide'):
                self._panel(FINDINGS, tr('Findings'), 'lightbulb', POSTS, map(post_html, c.findings), len(c.findings))
                self._panel(NOTES, tr('Notes on manuscripts'), 'chat_bubble_outline', NOTES,
                            map(note_html, c.notes), len(c.notes))
            with ui.element('div').classes('cm-narrow'):
                rows = joined(c)
                self._panel(JOINS, tr('Joins'), tool_icon('joins'), JOINS, map(_joined_html, rows), len(rows))
                self._panel(CORRECTIONS, tr('Corrected readings'), 'edit', CORRECTIONS,
                            map(correction_html, c.corrections), len(c.corrections))
        _taking_part()

    def _panel(self, key: str, title: str, icon: str, part: str, rows: Iterable[str], count: int) -> None:
        """The newest rows of one kind, with the way to all of them."""
        most = SHOWN[key]
        with ui.element('section').classes('cm-panel'):
            with ui.element('div').classes('cm-panel-head'):
                ui.icon(icon).classes('cm-panel-icon').props('aria-hidden="true"')
                h2(title, classes='cm-panel-title')
                if count > most:
                    with ui.element('a').classes('cm-more') as link:
                        ui.label(tr('Show all'))
                    link.props(f'aria-label="{tr("Show all")}: {title}"')
                    self._go(link, key)
            if part in self.community.failed:
                _failed()
            elif not count:
                ui.label(tr('Nothing here yet.')).classes('cm-none')
            else:
                ui.html(''.join(html for html, _n in zip(rows, range(most))), sanitize=False).classes('w-full')

    # - one kind, in full -
    def _list(self, key: str, c: Community, title: bool = False) -> None:
        part, items, html_of, remove = {
            FINDINGS: (POSTS, c.findings, post_html, None),
            QUESTIONS: (POSTS, c.questions, post_html, None),
            JOINS: (JOINS, joined(c), _joined_html, self._remove_joined),
            CORRECTIONS: (CORRECTIONS, c.corrections, correction_html, self._remove_correction),
            NOTES: (NOTES, c.notes, note_html, self._remove_note),
        }[key]
        if title and not items:
            return
        with ui.element('section').classes('cm-panel'):
            if title:
                h2(dict((k, label) for k, label, _n in self.tabs())[key], classes='cm-panel-title')
            if part in c.failed:
                _failed()
            elif not items:
                ui.label(tr('Nothing here yet.')).classes('cm-none')
            elif not (self.admin and remove):
                ui.html(''.join(map(html_of, items)), sanitize=False).classes('w-full')
            else:
                for item in items:
                    with ui.element('div').classes('cm-admin-row'):
                        ui.html(html_of(item), sanitize=False).classes('cm-grow')
                        ui.button(tr('Delete'), icon='delete', on_click=lambda _e, it=item: remove(it)).props(
                            'flat dense no-caps color=negative').classes('cm-act')

    def _mine(self) -> None:
        with ui.element('div').classes('cm-single'):
            new = ui.element('div').classes('cm-news')
            for key in (QUESTIONS, FINDINGS, JOINS, CORRECTIONS, NOTES):
                self._list(key, self.mine, title=True)
            if not len(self.mine):
                ui.label(tr('What you share, join, correct and note will be listed here.')).classes('cm-none')
            with ui.element('a').props('href="/corrections"').classes('cm-more'):
                ui.label(tr('Change or delete them in My Edits & Comments'))
        ready = notices.kept(self.reader)
        if ready is not None:
            self._news(new, ready)
        else:
            background_tasks.create(self._bring_news(new), name='reader-news-mine')

    async def _bring_news(self, box: ui.element) -> None:
        news = await reader_news()
        # Another tab of this browser may have signed in as someone else meanwhile
        if news is not None and not client_gone(box) and GlobalAuthState.get_user_id() == self.reader:
            self._news(box, news)

    def _news(self, box: ui.element, news: notices.News) -> None:
        if not news.notices or box.is_deleted:
            return
        new = news.new(notices.seen(self.reader))
        with box, ui.element('section').classes('cm-panel'):
            h2(heading(new), classes='cm-panel-title')
            ui.html(notices_html(news.notices, new), sanitize=False).classes('w-full')
        notices.mark_seen(self.reader, news)

    # - an admin takes an item off -
    def _remove_note(self, note: Note) -> None:
        confirm(tr('Delete this note?'), tr('Delete'), lambda: self._removed([delete_comment(note.id)]))

    def _remove_correction(self, manuscript: CorrectedManuscript) -> None:
        confirm(tr('Delete this correction?'), tr('Delete'),
                lambda: self._removed([delete_correction(version) for version in manuscript.versions]),
                note=tr('The corrected pages of this manuscript by this reader: {n}. This cannot be undone.').format(
                    n=len(manuscript.pages)))

    def _remove_joined(self, item) -> None:
        if isinstance(item, Puzzle):
            confirm(tr('Hide this puzzle?'), tr('Hide'), lambda: self._removed([hide_published_join(item.id)]),
                    note=tr('It will no longer be shown on the Community page.'))
            return
        confirm(tr('Delete this join?'), tr('Delete'),
                lambda: self._removed([delete_fragment_join(join.id) for join in item.joins]),
                note=tr('The joins shown together here: {n}. This cannot be undone.').format(n=len(item.joins)))

    async def _removed(self, results: list) -> None:
        bad = next((r for r in results if 'error' in r), None)
        if bad:
            write_failed(bad)
        else:
            ui.notify(tr('Done'), type='positive')
        community = await community_now()
        if community is not None and not client_gone(self.body):
            self.community = community
            self.mine = community.of(self.reader)
            self._fill()


def _joined_html(item) -> str:
    return puzzle_html(item) if isinstance(item, Puzzle) else join_html(item)


def address(show: str) -> str:
    return '/discoveries' if show == ALL else f'/discoveries?show={show}'


def _failed() -> None:
    ui.label(tr('Could not load this section. Please refresh the page.')).classes('cm-none')


def _question(post: Post, more: int = 0) -> None:
    """The newest open question, before everything else."""
    text = plain(post.text, 330)
    with ui.element('section').classes('cm-question').props(f'aria-label="{tr("Open question")}"'):
        if post.places:
            ui.html(f'<a href="{post.url}" tabindex="-1" aria-hidden="true">'
                    f'{picture_html(post.places[0], width=600, eager=True)}</a>', sanitize=False).classes('cm-question-picture')
        with ui.element('div').classes('cm-body'):
            with ui.element('div').classes('cm-question-kind'):
                ui.icon('help_outline').props('aria-hidden="true"')
                ui.label(tr('Open question'))
            ui.html(_heading_html(post, 'h2') + f'<p class="cm-lead cm-whole" dir="{direction(text)}">{escape(text)}</p>',
                    sanitize=False).classes('w-full')
            with ui.element('div').classes('cm-question-foot'):
                ui.button(tr('Write an answer'), icon='edit').props(
                    f'href="{post.url}#answer" type=a color=primary no-caps unelevated')
                ui.html(byline_html(name_html(post.author, post.anonymous), day(post.created_at),
                                    escape(answers_text(post.replies, True)) if post.replies else ''), sanitize=False)
                if more:
                    with ui.element('a').props(f'href="{address(QUESTIONS)}"').classes('cm-more'):
                        ui.label(tr('More questions: {n}').format(n=more))


def _taking_part() -> None:
    """Where each kind of contribution is made: beside the manuscript."""
    ways = [('edit', '/browse', tr('Correct a reading'), tr('On a manuscript page, press Edit.')),
            (tool_icon('joins'), '/joins-lab', tr('Propose a join'), tr('In the Joins Lab, mark a fragment that fits.'))]
    if WEB_PUZZLE_ENABLED:
        ways.append((tool_icon('puzzle'), '/puzzle', tr('Publish a puzzle'),
                     tr('Lay the pieces together in the Fragment Puzzle.')))
    ways.append(('chat_bubble_outline', '/browse', tr('Leave a note'), tr('On a manuscript page, press Comment or ask.')))
    with ui.element('section').classes('cm-part'):
        h2(tr('Taking part'), classes='cm-part-title')
        with ui.element('div').classes('cm-part-ways'):
            for icon, href, title, text in ways:
                with ui.element('a').props(f'href="{href}"').classes('cm-way'):
                    ui.icon(icon).props('aria-hidden="true"')
                    with ui.element('div'):
                        ui.label(title).classes('cm-way-title')
                        ui.label(text).classes('cm-way-text')


async def create_community_page(show: str = '') -> None:
    """Draw the front page. *show*: the tab the address asks for."""
    with ui.element('div').classes('cm'):
        with ui.element('div').classes('cm-top'):
            with ui.element('div').classes('cm-top-words'):
                h1(tr('Community'), classes='cm-h1')
                ui.label(tr('What readers of the Genizah found, asked and joined.')).classes('cm-soft')
            with ui.element('div').classes('cm-top-buttons'):
                ui.button(tr('Ask a question'), icon='help_outline').props(
                    'href="/discoveries/share?kind=question" type=a outline color=primary no-caps')
                ui.button(tr('Share a finding'), icon='add').props(
                    'href="/discoveries/share" type=a color=primary no-caps unelevated')
        community = await community_now()
        if community is None:
            _failed()
            return
        _Front(community, show).draw()


__all__ = ['address', 'community_now', 'correction_html', 'create_community_page', 'join_html', 'joined', 'note_html',
           'post_html', 'puzzle_html']
