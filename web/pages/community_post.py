# -*- coding: utf-8 -*-
"""One post of the Community page with its answers, and one manuscript's corrected readings.

* ``/discoveries/<id>`` -- the manuscript's image on one side, the whole text on the other, the answers
  under it and the box to write one. Its author can edit and delete it, and mark a question answered; an
  admin can pin and hide it.
* ``/discoveries/correction/<id>`` -- each page one reader corrected in one manuscript: the image beside
  what changed (web/components/changed_words.py).

A visitor who writes an answer before signing in keeps it: the text waits in their session, and sign-in
comes back to this page (``auth_state.return_here``). Tests: tests/test_community_post.py.
"""
from __future__ import annotations

import logging
from dataclasses import replace
from html import escape
from typing import Optional

from nicegui import run, ui

from web.auth_state import GlobalAuthState, create_login_dialog, return_here
from web.bounded_io import bounded_io_bound
from web.client_guard import client_gone, show_load_error
from web.clipboard import copy_text_to_clipboard
from web.community_feed import QUESTION, CorrectedManuscript, Place, Post, volume_of
from web.components.changed_words import draw_changes
from web.components.typography import h1, h2
from web.pages.community import READS
from web.pages.community_parts import (
    KIND_ICONS, KIND_WORDS, answers_text, back_link, byline_html, confirm, day, describe, direction, draw_text,
    image_name, name_html, picture_url, shelfmark_html, who, write_failed)
from web.safe_storage import safe_user_pop, safe_user_set
from web.site_head import SITE_URL, record_library
from web.supabase_client import (
    DISCOVERY_RESPONSE_MAX_CHARS, create_discovery_response, delete_correction, delete_discovery,
    delete_discovery_response, discovery_responses_ready, get_discovery_responses, get_my_discovery_response_ids,
    get_my_discovery_vote, get_user_client, hide_discovery, set_discovery_answered, set_discovery_pinned,
    vote_discovery)
from web.translations import get_language, is_rtl, tr

logger = logging.getLogger(__name__)

#: The answer a visitor wrote before signing in: ``{'post': id, 'text': …, 'anonymous': …}``.
_KEPT_ANSWER = 'community_answer'


def pages_of(sys_id: str, volume: str = '') -> int:
    """How many images the manuscript, or this volume of it, has; 0 when it is not known now, so not to be
    kept. With several volumes and none named, the first's. Blocking (the index; the library, where there is
    no transcription): on a thread."""
    from genizah_core import resolve_volume_suffix
    from shared.shelfmark_tree_details import image_count
    from web.state import state
    if not state.is_ready():
        return 0
    volume = volume or volume_of(sys_id, None)
    return image_count(sys_id, state.meta_mgr, state.searcher, volume, resolve_volume_suffix(sys_id, volume))


class PictureBox:
    """A manuscript's image with its name under it, and the arrows to its other images."""

    def __init__(self, places: tuple, arrows: bool = True) -> None:
        self._places = places
        self._place = places[0]
        self._total = 0
        with ui.element('aside').classes('cm-picture-box'):
            self._frame = ui.element('div').classes('cm-picture-frame')
            with ui.element('div').classes('cm-picture-foot'):
                with ui.element('div').classes('cm-line'):
                    self._name = ui.html('', sanitize=False)
                    with ui.element('div').classes('cm-arrows') as self._arrows:
                        back, on = ('chevron_right', 'chevron_left') if is_rtl() else ('chevron_left', 'chevron_right')
                        self._prev = ui.button(icon=back, on_click=lambda: self._step(-1)).props(
                            f'flat dense round aria-label="{tr("Previous image")}"')
                        self._count = ui.label()
                        self._next = ui.button(icon=on, on_click=lambda: self._step(1)).props(
                            f'flat dense round aria-label="{tr("Next image")}"')
                self._library = ui.label().classes('cm-soft')
                self._browse = ui.button(tr('Open in Browse'), icon='open_in_new').props(
                    'type=a flat dense no-caps').classes('cm-act')
                if len(places) > 1:
                    ui.label(tr('The manuscripts of this post')).classes('cm-soft')
                    with ui.element('div').classes('cm-chips'):
                        for place in places:
                            ui.button(place.shelfmark or place.sys_id, on_click=lambda _e, p=place: self.show(p)).props(
                                'outline dense no-caps dir=ltr translate=no')
        self._arrows.set_visibility(False)
        self._draw()
        if arrows:
            ui.timer(0, self._count_pages, once=True)

    def _draw(self) -> None:
        place = self._place
        self._frame.clear()
        url = picture_url(place, 1200)
        with self._frame:
            if url:
                name = f'{place.shelfmark or place.sys_id}, {image_name(place)}'
                image = ui.element('img').on('error', js_handler="(e) => e.target.classList.add('is-missing')")
                image.props.update(src=url, alt=name)       # as they are: a property is not HTML
        self._name.set_content(shelfmark_html(place))
        self._library.set_text(record_library(get_language(), describe(place.sys_id)[2]))
        self._browse.props['href'] = place.browse_url
        self._browse.update()
        self._browse.set_visibility(bool(place.browse_url))
        self._arrows.set_visibility(self._total > 1)
        at = place.page or 1
        self._count.set_text(f'{image_name(place)} / {self._total}')
        self._prev.set_enabled(at > 1)
        self._next.set_enabled(at < self._total)

    async def _count_pages(self) -> None:
        sys_id, volume = self._place.sys_id, self._place.volume
        if not sys_id:
            return
        try:
            total = await run.io_bound(pages_of, sys_id, volume)
        except Exception as e:
            logger.info('the images of %s could not be counted: %s', sys_id, e)
            return
        if (sys_id, volume) == (self._place.sys_id, self._place.volume) and not client_gone(self._frame):
            self._total = total or 0
            self._draw()

    def _step(self, by: int) -> None:
        at = max(1, min(self._total or 1, (self._place.page or 1) + by))
        self._place = replace(self._place, page=at)
        self._draw()

    async def show(self, place: Place) -> None:
        self._place, self._total = place, 0
        self._draw()
        await self._count_pages()


def citation(post: Post) -> str:
    """How a paper names the post: who, what, where, when, and its address."""
    name = who(post.author, post.anonymous)
    return f'{name}, "{post.title}", {tr("Dicta Genizah Search, Community")}, {day(post.created_at, long=True)}, {SITE_URL}{post.url}'


# --- a post ----------------------------------------------------------------------------------------

def _head(post: Post) -> None:
    mine = bool(post.author.id) and post.author.id == GlobalAuthState.get_user_id()
    question = post.kind == QUESTION
    with ui.element('div').classes('cm-question-kind'):
        ui.icon(KIND_ICONS[post.kind]).props('aria-hidden="true"')
        ui.label(tr('Open question') if post.open_question else tr('Answered question') if question
                 else tr(KIND_WORDS[post.kind]))
    h1(post.title or tr(KIND_WORDS[post.kind]), classes='cm-post-title',
       style=f'direction: {direction(post.title)} !important; '
             f'text-align: {"right" if direction(post.title) == "rtl" else "left"} !important;')
    with ui.element('div').classes('cm-post-line'):
        ui.html(byline_html(name_html(post.author, post.anonymous), escape(post.author.affiliation),
                            day(post.created_at, long=True)), sanitize=False)
        with ui.element('div').classes('cm-acts'):
            _helpful(post)
            ui.button(tr('Copy link'), icon='link', on_click=lambda: copy_text_to_clipboard(
                f'{SITE_URL}{post.url}', success_message=tr('Link copied'))).props('flat dense no-caps').classes('cm-act')
            ui.button(tr('How to cite'), icon='format_quote', on_click=lambda: cite.set_visibility(not cite.visible)).props(
                'flat dense no-caps').classes('cm-act')
            if mine:
                ui.button(tr('Edit'), icon='edit').props(
                    f'href="{post.url}/edit" type=a flat dense no-caps').classes('cm-act')
            if question and (mine or GlobalAuthState.is_admin()):
                ui.button(tr('Mark as answered') if post.open_question else tr('Open it again'), icon='check',
                          on_click=lambda: _changed(set_discovery_answered(post.id, post.open_question), post)).props(
                    'flat dense no-caps').classes('cm-act')
            if GlobalAuthState.is_admin():
                ui.button(tr('Unpin') if post.pinned else tr('Pin'), icon='push_pin',
                          on_click=lambda: _changed(set_discovery_pinned(post.id, not post.pinned), post)).props(
                    'flat dense no-caps').classes('cm-act')
                ui.button(tr('Hide'), icon='visibility_off', on_click=lambda: confirm(
                    tr('Hide this post?'), tr('Hide'), lambda: _gone(hide_discovery(post.id)),
                    note=tr('No one will see it, and it cannot be shown again from here.'))).props(
                    'flat dense no-caps color=negative').classes('cm-act')
            if mine or GlobalAuthState.is_admin():
                ui.button(tr('Delete'), icon='delete', on_click=lambda: confirm(
                    tr('Delete this post?'), tr('Delete'), lambda: _gone(delete_discovery(post.id)))).props(
                    'flat dense no-caps color=negative').classes('cm-act')
    with ui.element('div').classes('cm-cite') as cite:
        text = citation(post)
        ui.label(text).props(f'dir={direction(post.title)}')
        ui.button(tr('Copy'), icon='content_copy', on_click=lambda: copy_text_to_clipboard(
            text, success_message=tr('Copied'))).props('flat dense no-caps').classes('cm-act')
    cite.set_visibility(False)


def _changed(result: dict, post: Post) -> None:
    if 'error' in result:
        write_failed(result)
        return
    ui.navigate.to(post.url)


def _gone(result: dict) -> None:
    if 'error' in result:
        write_failed(result)
        return
    ui.navigate.to('/discoveries')


def _helpful(post: Post) -> None:
    """One button: this helped me. Pressed again, it takes that back."""
    def show(count: int, on: bool) -> None:
        button.set_text(tr('Helpful') + (f' ({count})' if count else ''))
        button.props('icon=thumb_up' if on else 'icon=o_thumb_up').props(f'aria-pressed={"true" if on else "false"}')

    def press() -> None:
        if not GlobalAuthState.is_logged_in():
            _sign_in(post.url)
            return
        result = vote_discovery(post.id, 'up')
        if 'error' in result:
            write_failed({})
            return
        show(result['upvotes'], result['vote'] == 1)

    button = ui.button(on_click=press).props('flat dense no-caps data-testid="community-helpful"').classes('cm-act')
    show(post.helpful, False)
    if not GlobalAuthState.is_logged_in():
        return

    async def mine(user_id=GlobalAuthState.get_user_id()) -> None:
        try:
            vote = await bounded_io_bound(READS, get_my_discovery_vote, post.id, user_id, client=get_user_client())
        except Exception as e:          # the button then shows the count alone
            logger.info("the visitor's vote on %s could not be read: %s", post.id, e)
            return
        if vote == 1 and not client_gone(button):
            show(post.helpful, True)
    ui.timer(0, mine, once=True)


def _sign_in(path: str) -> None:
    """Open the sign-in window; both ways of signing in come back to *path*."""
    return_here(path)
    create_login_dialog().open()


# --- answers ---------------------------------------------------------------------------------------

def read_answers(post_id: int, *, client, signed_in: bool) -> tuple:
    """The answers, oldest first, and the ids of the visitor's own. Runs in a worker; the client and
    *signed_in* come from the page, whose sign-in a worker does not know."""
    answers = get_discovery_responses(post_id, client=client)
    return answers, (get_my_discovery_response_ids(post_id, client=client) if answers and signed_in else set())


class Answers:
    """The answers to one post, and the box to write one."""

    def __init__(self, post: Post) -> None:
        self.post = post
        self.question = post.kind == QUESTION
        with ui.element('section').classes('cm-panel cm-answers').props('id=answer') as self.section:
            self.title = h2(answers_text(post.replies, self.question) if post.replies else self._invitation(),
                            classes='cm-panel-title')
            self.list = ui.element('div').classes('w-full')
            self.form = ui.element('div').classes('cm-answer-form')
        if post.replies:
            with self.list:
                ui.spinner(size='md')
        self._draw_form()
        ui.timer(0, self.load, once=True)

    def _invitation(self) -> str:
        return tr('Do you know the answer?') if self.question else tr('Anything to add?')

    async def load(self) -> None:
        try:
            loaded = await bounded_io_bound(READS, read_answers, self.post.id, client=get_user_client(),
                                            signed_in=GlobalAuthState.is_logged_in())
        except Exception as e:
            logger.warning('the answers to %s could not be read: %s', self.post.id, e)
            show_load_error(self.list)
            return
        if loaded is None or client_gone(self.list):        # the site is stopping, or the tab was closed
            return
        answers, mine = loaded
        self.list.clear()
        self.section.set_visibility(discovery_responses_ready())     # a database without the table: no answers here
        self.title.text = answers_text(len(answers), self.question) if answers else self._invitation()
        with self.list:
            for row in answers:
                self._draw_answer(row, row.get('id') in mine)

    def _draw_answer(self, row: dict, mine: bool) -> None:
        profile = row.get('profiles') or {}
        name = '' if row.get('is_anonymous') else profile.get('full_name') or profile.get('username') or ''
        with ui.element('article').classes('cm-row cm-answer'):
            with ui.element('div').classes('cm-post-line'):
                ui.html(byline_html(f'<strong><bdi>{escape(name or tr("Anonymous"))}</bdi></strong>',
                                    day(row.get('created_at') or '')), sanitize=False)
                acts = ui.element('div').classes('cm-acts')
            translate = draw_text(row.get('content') or '')
            with acts:
                translate()
                if mine:
                    ui.button(tr('Delete'), icon='delete', on_click=lambda: confirm(
                        tr('Delete this reply?'), tr('Delete'), lambda: self._delete(row['id']))).props(
                        'flat dense no-caps color=negative').classes('cm-act')

    def _draw_form(self) -> None:
        kept = safe_user_pop(_KEPT_ANSWER) or {}
        kept = kept if kept.get('post') == self.post.id else {}
        with self.form:
            ui.label(tr('Do you know this text, or read a word differently? Write it here.') if self.question
                     else tr('Another copy, an edition, a correction: write it here.')).classes('cm-soft')
            self.box = ui.textarea(value=kept.get('text', ''),
                                   placeholder=tr('Your answer') if self.question else tr('Your reply')).props(
                f'outlined rows=4 maxlength={DISCOVERY_RESPONSE_MAX_CHARS} input-class="cm-auto" dir=auto '
                f'aria-label="{tr("Your answer") if self.question else tr("Your reply")}"').classes('w-full')
            with ui.element('div').classes('cm-form-foot'):
                self.anonymous = ui.checkbox(tr('Without my name'), value=bool(kept.get('anonymous')))
                label = (tr('Post the answer') if self.question else tr('Post the reply')) \
                    if GlobalAuthState.is_logged_in() else tr('Sign in and post')
                self.send = ui.button(label, on_click=self._post).props('color=primary no-caps unelevated')

    async def _post(self) -> None:
        text = (self.box.value or '').strip()
        if not text:
            ui.notify(tr('Write something first.'), type='warning')
            return
        if not GlobalAuthState.is_logged_in():
            safe_user_set(_KEPT_ANSWER, {'post': self.post.id, 'text': text, 'anonymous': bool(self.anonymous.value)})
            _sign_in(self.post.url)
            return
        self.send.disable()             # a second press while the first is on its way posted it twice
        try:
            result = create_discovery_response(self.post.id, GlobalAuthState.get_user_id(), text,
                                               is_anonymous=bool(self.anonymous.value))
        finally:
            self.send.enable()
        if 'error' in result:
            ui.notify(tr('Could not post the reply. Try again later.'), type='negative')
            return
        self.box.value = ''
        ui.notify(tr('Reply posted'), type='positive')
        await self.load()

    async def _delete(self, answer_id: int) -> None:
        result = delete_discovery_response(int(answer_id))
        if 'error' in result:
            write_failed(result)
            return
        ui.notify(tr('Reply deleted'), type='positive')
        await self.load()


def create_post_page(post: Post) -> None:
    with ui.element('div').classes('cm'):
        back_link()
        with ui.element('div').classes('cm-pair' if post.places else 'cm-single'):
            if post.places:
                PictureBox(post.places)
            with ui.element('article').classes('cm-article'):
                _head(post)
                translate = draw_text(post.text, 'cm-text cm-post-text')
                translate()
                Answers(post)


def create_missing_page() -> None:
    """The post or the correction is not there: deleted, hidden, or never was."""
    with ui.element('div').classes('cm'):
        back_link()
        h1(tr('This is no longer here'), classes='cm-h1')
        ui.label(tr('It was removed, or the address is not right.')).classes('cm-soft')


# --- a correction ----------------------------------------------------------------------------------

def create_correction_page(manuscript: CorrectedManuscript, correction_id: Optional[int] = None) -> None:
    place = manuscript.place
    with ui.element('div').classes('cm'):
        back_link()
        with ui.element('div').classes('cm-top'):
            with ui.element('div').classes('cm-top-words'):
                h1(tr('Corrected reading: {shelfmark}').format(shelfmark=f'\u2066{place.shelfmark or place.sys_id}\u2069'),
                   classes='cm-h1')
                ui.html(byline_html(name_html(manuscript.author), escape(manuscript.author.affiliation),
                                    day(manuscript.created_at, long=True)), sanitize=False)
            if GlobalAuthState.is_admin():
                ui.button(tr('Delete'), icon='delete', on_click=lambda: confirm(
                    tr('Delete this correction?'), tr('Delete'), lambda: _delete_pages(manuscript),
                    note=tr('The corrected pages of this manuscript by this reader: {n}. This cannot be undone.').format(
                        n=len(manuscript.pages)))).props('flat dense no-caps color=negative')
        for page in manuscript.pages:
            with ui.element('section').classes('cm-pair').props(f'id=correction-{page.id}'):
                PictureBox((page.place,), arrows=False)
                with ui.element('div').classes('cm-article cm-panel'):
                    if page.place.page:
                        h2(image_name(page.place) if page.place.volume else f'{tr("Image")} {page.place.page}',
                           classes='cm-panel-title')
                    draw_changes(page.original, page.corrected)
    if correction_id and len(manuscript.pages) > 1 and correction_id != manuscript.pages[0].id:
        ui.run_javascript(f'document.getElementById("correction-{int(correction_id)}")?.scrollIntoView();')


def _delete_pages(manuscript: CorrectedManuscript) -> None:
    results = [delete_correction(version) for version in manuscript.versions]
    _gone(next((r for r in results if 'error' in r), results[0]))


__all__ = ['Answers', 'PictureBox', 'citation', 'create_correction_page', 'create_missing_page',
           'create_post_page', 'pages_of', 'read_answers']
