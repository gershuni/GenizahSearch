# -*- coding: utf-8 -*-
"""What the Community pages share: a post's text, names, dates, pictures, and the frame of a panel.

The functions that end in ``_html`` give HTML as a string, every value escaped in them. What a reader
wrote is never drawn as HTML: ``text_html`` escapes it, then makes links of the addresses in it -- one
that opens a manuscript in Browse is shown as its shelfmark. How things are said is shared/community_words.py,
the desktop's too.
"""
from __future__ import annotations

import logging
from dataclasses import replace
from html import escape
from typing import Callable, Optional
from urllib.parse import urlsplit

from nicegui import run, ui

from shared import community_words as words
from shared.community import Author, Place, volume_of
from shared.community_words import JOIN_WORDS, KIND_ICONS, KIND_WORDS, direction, plain
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.components.candidate_grid import build_thumbnail_url
from web.components.translate_button import detect_language, translate_text
from web.translations import get_language, is_rtl, tr
from web.verbatim import ATTR as VERBATIM

logger = logging.getLogger(__name__)


def day(value: str, long: bool = False) -> str:
    """A date as a reader says it (``words.day``), in the page's language."""
    return words.day(value, get_language(), long)


def who(author: Author, anonymous: bool = False) -> str:
    return words.who(author, tr, anonymous)


def answers_text(count: int, question: bool) -> str:
    return words.answers_text(count, question, tr)


def byline_html(*parts: str) -> str:
    """The quiet line under an item: *parts* are HTML, the empty ones left out."""
    return ('<div class="cm-by">' + '<span class="cm-dot" aria-hidden="true">·</span>'.join(
        f'<span>{part}</span>' for part in parts if part) + '</div>')


def name_html(author: Author, anonymous: bool = False) -> str:
    return f'<bdi>{escape(who(author, anonymous))}</bdi>'


# --- manuscripts -----------------------------------------------------------------------------------

def describe(sys_id: str) -> tuple:
    """``(shelfmark, title, library code)`` of a manuscript, in memory."""
    from web.pages.browse_start import describe_manuscript
    try:
        return describe_manuscript(sys_id)
    except Exception:
        return '', '', ''


def shelfmark_html(place: Place, link: bool = True, url: str = '') -> str:
    """The shelfmark, left to right in both languages, opening the manuscript in Browse, or *url*."""
    name = escape(place.shelfmark or place.sys_id)
    url = url or place.browse_url
    if link and url:
        return f'<a class="cm-shelfmark" dir="ltr" {VERBATIM} href="{escape(url)}">{name}</a>'
    return f'<bdi class="cm-shelfmark" dir="ltr" {VERBATIM}>{name}</bdi>'


def image_name(place: Place) -> str:
    return words.image_name(place, tr)


#: Within ``web/api.py``'s SMALL_IMAGE_WIDTH: where NLI does not give the image, another library's comes.
CARD_PICTURE = 320


def picture_url(place: Place, width: int = CARD_PICTURE) -> str:
    if not CORPUS_SYS_ID_RE.fullmatch(place.sys_id or ''):
        return ''
    url = build_thumbnail_url(place.sys_id, place.page, place.shelfmark, describe(place.sys_id)[2], width) or ''
    if place.volume and url.startswith('/api/nli_image_by_sysid/'):
        url += f'&suffix={place.volume_number}'
    return url


def picture_html(place: Place, classes: str = '', width: int = CARD_PICTURE, eager: bool = False) -> str:
    """The manuscript's picture; its place stays empty where there is none."""
    url = picture_url(place, width)
    if not url:
        return ''
    loading = '' if eager else ' loading="lazy"'
    return (f'<img class="cm-picture {classes}" src="{escape(url)}" alt="{escape(place.shelfmark)}"{loading} '
            f'decoding="async" onerror="this.classList.add(\'is-missing\')">')


# --- what a reader wrote ---------------------------------------------------------------------------

def _link_html(url: str, place: Optional[Place]) -> str:
    """The link as it was written; one to a manuscript of this site shows its shelfmark and image."""
    parts = urlsplit(url)
    if parts.hostname in words.OWN_HOSTS:
        # One slash at its head: "//name" would open another site
        path = '/' + parts.path.lstrip('/\\') + (f'?{parts.query}' if parts.query else '') \
            + (f'#{parts.fragment}' if parts.fragment else '')
        shelfmark = describe(place.sys_id)[0] if place else ''
        if shelfmark:
            place = replace(place, shelfmark=shelfmark, volume=place.volume and volume_of(place.sys_id, place.volume))
            image = f' <span>{escape(image_name(place))}</span>' if place.page else ''
            return f'<span class="cm-inline">{shelfmark_html(place, url=path)}{image}</span>'
        return f'<a dir="ltr" href="{escape(path)}">{escape(parts.path.strip("/") or parts.hostname)}</a>'
    return f'<a dir="ltr" href="{escape(url)}" target="_blank" rel="nofollow ugc noopener">{escape(url)}</a>'


def _inline_html(text: str) -> str:
    """*text* escaped, with its addresses and its ``[[shelfmark:…|id:…]]`` mentions as links."""
    return ''.join(_link_html(url, place) if url else shelfmark_html(place) if place else escape(piece)
                   for piece, url, place in words.pieces(text))


def text_html(text: str) -> str:
    """What a reader wrote, a paragraph at a time, each in the direction of its own language."""
    return ''.join(f'<p dir="{direction(part)}">{"<br>".join(map(_inline_html, part.split(chr(10))))}</p>'
                   for part in words.paragraphs(text))


def draw_text(text: str, classes: str = 'cm-text') -> Callable:
    """Draw what a reader wrote. Returns a function that draws its Translate button where it is called;
    it draws none for a text in the page's own language."""
    body = ui.html(text_html(text), sanitize=False).classes(classes)
    source = detect_language(text)

    def button() -> Optional[ui.button]:
        target = 'he' if is_rtl() else 'en'
        if source == target or not text.strip():
            return None
        state = {'translated': None, 'on': False}

        async def toggle() -> None:
            if state['translated'] is None:
                b.props('loading')
                state['translated'] = await run.io_bound(translate_text, text, source, target)
                b.props(remove='loading')
                if not state['translated']:
                    state['translated'] = None
                    ui.notify(tr('Translation failed'), type='warning')
                    return
            state['on'] = not state['on']
            body.set_content(text_html(state['translated'] if state['on'] else text))
            b.set_text(tr('Show original') if state['on'] else tr('Translate'))

        b = ui.button(tr('Translate'), icon='translate', on_click=toggle).props('flat dense no-caps').classes('cm-act')
        return b
    return button


# --- the frame -------------------------------------------------------------------------------------

def write_failed(result: dict) -> None:
    """Say that nothing was written, in the page's words (the database's are for the log)."""
    ui.notify(tr('Nothing was changed. You may not have permission.') if result.get('no_rows')
              else tr('It could not be saved. Try again later.'), type='negative')


def confirm(question: str, action: str, on_yes: Callable, note: Optional[str] = None) -> None:
    """Ask before *on_yes* (which may be a coroutine function) is called."""
    with ui.dialog() as dialog, ui.card().classes('p-5 gap-3'):
        ui.label(question).classes('font-bold')
        ui.label(note or tr('This action cannot be undone.')).classes('text-sm').style('color: var(--text-secondary);')
        with ui.row().classes('w-full justify-end gap-2'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')

            async def yes() -> None:
                dialog.close()
                result = on_yes()
                if hasattr(result, '__await__'):
                    await result
            ui.button(action, on_click=yes).props('color=negative no-caps')
    dialog.open()


def back_link() -> None:
    arrow = 'arrow_forward' if is_rtl() else 'arrow_back'
    with ui.element('a').props('href="/discoveries"').classes('cm-back'):
        ui.icon(arrow).props('aria-hidden="true"')
        ui.label(tr('Community'))


__all__ = ['JOIN_WORDS', 'KIND_ICONS', 'KIND_WORDS', 'answers_text', 'back_link', 'byline_html', 'confirm', 'day',
           'describe', 'direction', 'draw_text', 'name_html', 'picture_html', 'picture_url', 'plain',
           'shelfmark_html', 'text_html', 'who', 'write_failed']
