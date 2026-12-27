# -*- coding: utf-8 -*-
"""Share a finding, name a text, or ask the other readers: one form, and the same form to edit a post.

``/discoveries/share`` opens empty, or about a manuscript (``?sys_id=…&page=…``, the way Browse opens it)
and as a question (``?kind=question``); ``/discoveries/<id>/edit`` opens a post for its author.

The manuscripts come from a typed shelfmark (resolved as everywhere: ``web.services.resolve_shelfmark``),
Pick from the shelf, or the last ones the reader opened. Each keeps its system number, so the post is found
from its manuscript. What was written before signing in is kept in the visitor's session and is here again
after it, and so is what was begun in the comment window (web/components/comment_dialog.py), which is how the
form is opened from the tools' pages. Tests: tests/render_smoke/test_community_share_form.py.
"""
from __future__ import annotations

import logging
from dataclasses import astuple, replace
from html import escape
from typing import Optional

from nicegui import run, ui

from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web import community_feed as feed
from web.auth_state import GlobalAuthState, create_login_dialog, return_here
from web.client_guard import client_gone
from web.community_feed import FINDING, IDENTIFICATION, QUESTION, Author, Place, Post, volume_of
from web.components.shelf_pick import shelf_pick_button
from web.components.typography import h1, h2
from web.io_bound_result import INTERRUPTED, io_bound
from web.pages.community_parts import (
    KIND_WORDS, back_link, byline_html, describe, direction, picture_html, plain, shelfmark_html, write_failed)
from web.pages.community_post import pages_of
from web.safe_storage import safe_user_pop, safe_user_set
from web.site_head import record_library
from web.supabase_client import create_discovery, update_discovery
from web.translations import get_language, tr

logger = logging.getLogger(__name__)

SHARE_URL = '/discoveries/share'
#: What a visitor wrote before signing in, or in the comment window (``write_about``).
_KEPT = 'community_draft'
#: The kinds of post: what each is, and what its text should say.
KINDS = (
    (IDENTIFICATION, 'What the text is', 'What did you find, and how do you know?'),
    (FINDING, 'Something new in it', 'What did you find, and how do you know?'),
    (QUESTION, 'Ask other readers', 'What do you want to know, and what did you check?'),
)
RECENT_SHOWN = 6


def with_shelfmark(title: str, places: list) -> str:
    """The title as it is posted: the first manuscript's shelfmark before it, unless the title has it."""
    title = ' '.join((title or '').split())
    mark = places[0].shelfmark if places else ''
    if not title or not mark or mark.casefold() in title.casefold():
        return title or mark
    return f'{mark}: {title}'


def write_about(kind: str, places: list, text: str = '') -> None:
    """Open the form with *places* (``Place``) and *text* in it: how the comment window hands over."""
    safe_user_set(_KEPT, {'kind': kind, 'title': '', 'text': text,
                          'places': [list(astuple(p)) for p in places]})
    ui.navigate.to(SHARE_URL)


class ShareForm:
    def __init__(self, kind: str, places: list, post: Optional[Post] = None) -> None:
        kept = {} if post else safe_user_pop(_KEPT) or {}
        self.post = post
        self.kind = kept.get('kind') or (post.kind if post else kind if kind in KIND_WORDS else IDENTIFICATION)
        self.places: list[Place] = list(post.places) if post else places or [
            Place(*entry) for entry in kept.get('places') or ()]
        self.totals: dict[tuple, int] = {}      # (manuscript, volume) -> its images, once known
        self.counting: set[tuple] = set()
        with ui.element('div').classes('cm-form'):
            h1(tr('Edit the post') if post else tr('Share with the community'), classes='cm-h1')
            self._draw_kinds()
            with self._field(tr('Which manuscript?')):
                self.manuscripts = ui.element('div').classes('cm-manuscripts')
                self._draw_adding()
            with self._field(tr('Title'), None if post else tr('The shelfmark is put before it by itself.')):
                self.title = ui.input(value=post.title if post else kept.get('title', ''), on_change=self._preview).props(
                    f'outlined dense dir=auto maxlength=300 aria-label="{tr("Title")}"').classes('w-full')
            with self._field(tr(self._ask()), tr('A link to a page in Browse is shown as its shelfmark. '
                                                 'You can edit the post later.')) as field:
                self.text = ui.textarea(value=post.text if post else kept.get('text', ''), on_change=self._preview).props(
                    f'outlined autogrow input-style="min-height: 9em" dir=auto aria-label="{tr("Text")}"').classes('w-full')
            self.asked = field.question
            with ui.element('div').classes('cm-form-foot cm-form-end'):
                self.anonymous = ui.checkbox(tr('Without my name'), on_change=self._preview,
                                             value=post.anonymous if post else bool(kept.get('anonymous')))
                with ui.element('div').classes('cm-top-buttons'):
                    ui.button(tr('Cancel')).props(
                        f'href="{post.url if post else "/discoveries"}" type=a outline color=primary no-caps')
                    self.send = ui.button(tr('Save') if post else tr('Post it') if GlobalAuthState.is_logged_in()
                                          else tr('Sign in and post'), on_click=self.submit).props(
                        'color=primary no-caps unelevated')
        with ui.element('aside').classes('cm-form-side'):
            with ui.element('section').classes('cm-panel'):
                h2(tr('How it will look'), classes='cm-part-title')
                self.preview = ui.html('', sanitize=False).classes('w-full')
            with ui.element('div').classes('cm-soft cm-elsewhere'):
                for text, href, label in ((tr('Two fragments that belong together?'), '/joins-lab', tr('Propose a join')),
                                          (tr('A word read wrong?'), '/browse', tr('Correct a reading'))):
                    with ui.element('div'):
                        ui.label(text).classes('cm-plain-inline')
                        with ui.element('a').props(f'href="{href}"'):
                            ui.label(label).classes('cm-plain-inline')
        self._draw_manuscripts()
        self._preview()

    # --- the parts of the form ---
    def _field(self, question: str, hint: Optional[str] = None) -> ui.element:
        field = ui.element('div').classes('cm-field')
        with field:
            field.question = ui.label(question).classes('cm-question-label')
            if hint:
                ui.label(hint).classes('cm-hint')
        return field

    def _ask(self) -> str:
        return next(ask for kind, _what, ask in KINDS if kind == self.kind)

    def _draw_kinds(self) -> None:
        self.buttons = {}
        with ui.element('div').classes('cm-kinds').props(f'role=group aria-label="{tr("Type")}"'):
            for kind, what, _question in KINDS:
                with ui.element('button').props('type=button').classes('cm-kind-choice').on(
                        'click', lambda _e, k=kind: self._choose(k)) as button:
                    ui.label(tr(KIND_WORDS[kind])).classes('cm-kind-name')
                    ui.label(tr(what)).classes('cm-soft')
                self.buttons[kind] = button
        self._mark_kind()

    def _mark_kind(self) -> None:
        for kind, button in self.buttons.items():
            on = kind == self.kind
            button.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            button.props(f'aria-pressed={"true" if on else "false"}')

    def _choose(self, kind: str) -> None:
        self.kind = kind
        self._mark_kind()
        self.asked.set_text(tr(self._ask()))
        self._preview()

    def _draw_adding(self) -> None:
        with ui.element('div').classes('cm-adding'):
            self.typed = ui.input(placeholder='T-S 13J1.1').props(
                f'outlined dense dir=ltr aria-label="{tr("Shelfmark")}"').classes('cm-grow')
            self.typed.on('keydown.enter', self._add_typed)
            self.add = ui.button(tr('Add'), icon='add', on_click=self._add_typed).props('outline color=primary no-caps')
            shelf_pick_button(lambda chosen: self.take(chosen['sys_id'], chosen['shelfmark']), confirm_label=tr('Select'),
                              props='flat no-caps color=primary', testid='community-shelf-pick')
        self.recent = ui.element('div').classes('cm-chips')
        ui.timer(0, self._offer_recent, once=True)

    async def _offer_recent(self) -> None:
        """The last manuscripts the reader opened, one press each."""
        if self.places or not GlobalAuthState.is_logged_in():
            return
        from web.pages.browse_start import my_recent_items
        try:
            items = await my_recent_items()
        except Exception as e:
            logger.info('the recent manuscripts could not be read: %s', e)
            return
        ids = list(dict.fromkeys(str(item.get('sys_id') or item.get('item_id') or '') for item in items or ()))
        ids = [sys_id for sys_id in ids if CORPUS_SYS_ID_RE.fullmatch(sys_id)][:RECENT_SHOWN]
        if client_gone(self.recent) or not ids:
            return
        with self.recent:
            ui.label(tr('Opened recently:')).classes('cm-soft')
            for sys_id in ids:
                name = describe(sys_id)[0] or sys_id
                ui.button(name, on_click=lambda _e, s=sys_id, n=name: self.take(s, n)).props(
                    'outline dense no-caps dir=ltr translate=no')

    # --- the manuscripts ---
    def take(self, sys_id: str, shelfmark: str = '', page: Optional[int] = None) -> None:
        """Add a manuscript, once."""
        if any(place.sys_id == sys_id for place in self.places):
            ui.notify(tr('It is already here.'), type='info')
            return
        self.places.append(Place(sys_id, shelfmark or describe(sys_id)[0] or sys_id, page))
        self.typed.value = ''
        self._draw_manuscripts()
        self._preview()

    async def _add_typed(self) -> None:
        typed = (self.typed.value or '').strip()
        if not typed:
            return
        if CORPUS_SYS_ID_RE.fullmatch(typed):
            self.take(typed)
            return
        from web.services import resolve_shelfmark
        self.add.props('loading')
        match = await io_bound(resolve_shelfmark, typed, 8)
        if client_gone(self.typed):
            return
        self.add.props(remove='loading')
        if match is INTERRUPTED:
            ui.notify(tr('Could not look it up. Try again.'), type='warning')
        elif match.total == 1 and match.kind != 'suggestions':
            self.take(match.manuscripts[0].sys_id, match.manuscripts[0].shelfmark)
        elif not match.manuscripts:
            ui.notify(tr('No manuscript with this shelfmark was found.'), type='warning')
        else:
            self._which(match.manuscripts)

    def _which(self, manuscripts: list) -> None:
        with ui.dialog() as dialog, ui.card().classes('p-5 gap-2 cm-which'):
            h2(tr('Which one?'), classes='cm-panel-title')
            for found in manuscripts:
                with ui.element('button').props('type=button').classes('cm-which-row').on(
                        'click', lambda _e, m=found: (dialog.close(), self.take(m.sys_id, m.shelfmark))):
                    ui.label(found.shelfmark or found.sys_id).classes('cm-shelfmark').props('dir=ltr translate=no')
                    ui.label(' · '.join(filter(None, (record_library(get_language(), found.library_code), found.title)))
                             ).classes('cm-soft')
        dialog.open()

    def _draw_manuscripts(self) -> None:
        self.manuscripts.clear()
        self.recent.set_visibility(not self.places)
        with self.manuscripts:
            for place in self.places:
                with ui.element('div').classes('cm-manuscript'):
                    ui.html(picture_html(place, width=300), sanitize=False)
                    with ui.element('div').classes('cm-grow'):
                        ui.html(shelfmark_html(place, link=False), sanitize=False)
                        ui.label(record_library(get_language(), describe(place.sys_id)[2])).classes('cm-soft')
                        if place.volume:
                            ui.label(f'{tr("Volume")} {place.volume_number}').classes('cm-soft')
                        numbers = list(range(1, self.totals.get((place.sys_id, place.volume), 0) + 1))
                        if (place.page or 0) > len(numbers):
                            numbers.append(place.page)          # it is posted, so it is shown
                        if numbers not in ([], [1]):
                            ui.select({None: tr('The whole manuscript'), **{n: f'{tr("Image")} {n}' for n in numbers}},
                                      value=place.page if place.page in numbers else None,
                                      on_change=lambda e, p=place: self._set_page(p, e.value)).props(
                                f'outlined dense options-dense aria-label="{tr("Image number")}"')
                    ui.button(tr('Remove'), icon='close', on_click=lambda _e, p=place: self._remove(p)).props(
                        'flat dense no-caps').classes('cm-act')
        ui.timer(0, self._count_images, once=True)

    async def _count_images(self) -> None:
        """How many images each manuscript has, for its choice of one. One that is not known now is asked for
        again when the manuscripts are next drawn."""
        news = False
        for key in [(p.sys_id, p.volume) for p in self.places if p.sys_id]:
            if key in self.totals or key in self.counting:
                continue
            self.counting.add(key)
            try:
                total = await run.io_bound(pages_of, *key)
            except Exception as e:
                logger.info('the images of %s could not be counted: %s', key[0], e)
                continue
            finally:
                self.counting.discard(key)
            if total:
                self.totals[key] = total
                news = news or total > 1
        if news and not client_gone(self.manuscripts):
            self._draw_manuscripts()

    def _set_page(self, place: Place, page: Optional[int]) -> None:
        self.places = [replace(p, page=page) if p is place else p for p in self.places]
        self._draw_manuscripts()
        self._preview()

    def _remove(self, place: Place) -> None:
        self.places = [p for p in self.places if p is not place]
        self._draw_manuscripts()
        self._preview()

    # --- what will be posted ---
    def posted_title(self) -> str:
        return ' '.join((self.title.value or '').split()) if self.post else with_shelfmark(self.title.value, self.places)

    def _preview(self, _event=None) -> None:
        if not hasattr(self, 'preview'):
            return
        title, text = self.posted_title(), plain(self.text.value or '', 220)
        profile = GlobalAuthState.get_profile() or {}
        name = '' if self.anonymous.value else profile.get('full_name') or profile.get('username') or ''
        author = Author(name=name)
        self.preview.set_content(
            (picture_html(self.places[0], 'cm-wide-picture') if self.places else '')
            + f'<h3 class="cm-title" dir="{direction(title)}">{escape(title or tr("Title"))}</h3>'
            + f'<p class="cm-lead" dir="{direction(text)}">{escape(text)}</p>'
            + byline_html(f'<span class="cm-kind">{escape(tr(KIND_WORDS[self.kind]))}</span>',
                          f'<bdi>{escape(author.name or tr("Anonymous"))}</bdi>' if name or self.anonymous.value else ''))

    async def submit(self) -> None:
        title, text = self.posted_title(), (self.text.value or '').strip()
        if not (self.title.value or '').strip() or not text:
            ui.notify(tr('Please fill in title and description'), type='warning')
            return
        if not GlobalAuthState.is_logged_in():
            safe_user_set(_KEPT, {'kind': self.kind, 'title': self.title.value, 'text': self.text.value,
                                  'places': [list(astuple(p)) for p in self.places],
                                  'anonymous': bool(self.anonymous.value)})
            return_here(SHARE_URL)
            create_login_dialog().open()
            return
        # An image chosen here is the first volume's where none is named; one that was in the post stays as it was
        there = self.post.places if self.post else ()
        places = [replace(p, volume=p.volume or volume_of(p.sys_id, None)) if p.page and p not in there else p
                  for p in self.places]
        shelfmarks = [{'document_id': p.sys_id, 'shelfmark': p.shelfmark, 'page_number': p.page,
                       **({'ie_id': p.volume} if p.volume else {})} for p in places]
        self.send.disable()             # a second press while the first is on its way posted it twice
        try:
            if self.post:
                result = update_discovery(self.post.id, {
                    'title': title, 'content': text, 'type': self.kind, 'shelfmarks': shelfmarks,
                    'is_anonymous': bool(self.anonymous.value)})
            else:
                result = create_discovery(GlobalAuthState.get_user_id(), title, text, self.kind, shelfmarks,
                                          is_anonymous=bool(self.anonymous.value))
        finally:
            self.send.enable()
        if 'error' in result:
            write_failed(result)
            return
        row = result.get('discovery') or result.get('row') or {}
        ui.navigate.to(feed.post_url(row['id']) if row.get('id') else '/discoveries')


def create_share_page(kind: str = '', sys_id: str = '', page: Optional[int] = None) -> None:
    places = [Place(sys_id, describe(sys_id)[0] or sys_id, page)] if CORPUS_SYS_ID_RE.fullmatch(sys_id or '') else []
    with ui.element('div').classes('cm'):
        back_link()
        with ui.element('div').classes('cm-share'):
            ShareForm(kind, places)


def create_edit_page(post: Post) -> None:
    """The form on a post, for its author; anyone else is told so."""
    with ui.element('div').classes('cm'):
        back_link()
        if not post.author.id or post.author.id != GlobalAuthState.get_user_id():
            h1(tr('Edit the post'), classes='cm-h1')
            ui.label(tr('Only its author can edit it. Sign in to the account that posted it.')).classes('cm-soft')
            return
        with ui.element('div').classes('cm-share'):
            ShareForm(post.kind, [], post)


__all__ = ['KINDS', 'SHARE_URL', 'ShareForm', 'create_edit_page', 'create_share_page', 'with_shelfmark',
           'write_about']
