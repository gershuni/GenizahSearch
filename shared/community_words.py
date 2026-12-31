# -*- coding: utf-8 -*-
"""How the community's items are said: dates, names, counts, titles, notices, and the addresses in what readers
wrote. The website's pages (web/pages/community_parts.py) and the desktop's tab (desktop/community_tab.py) each
draw them in their own way.

``tr`` and ``lang`` ('he' or 'en') are given by the app; the strings are in shared/genizah_translations.py. What
a reader wrote is never normalized. Tests: tests/test_community_shared.py, tests/test_community_post.py.
"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Callable, Iterable
from urllib.parse import urlsplit

from shared.community import (FINDING, IDENTIFICATION, QUESTION, Author, CorrectedManuscript, Place, Post,
                              linked_place)
from shared.community_notices import ALSO_ANSWERED, ANSWERED, APPROVED, Notice

Tr = Callable[[str], str]

SITE = 'https://genizahsearch.com'
OWN_HOSTS = {'genizahsearch.com', 'www.genizahsearch.com'}

KIND_WORDS = {QUESTION: 'Question', IDENTIFICATION: 'Identification', FINDING: 'Finding'}
KIND_ICONS = {QUESTION: 'help_outline', IDENTIFICATION: 'local_offer', FINDING: 'lightbulb'}
JOIN_WORDS = {'physical': 'Physical join', 'content': 'Same composition', 'uncertain': 'Possible join'}
#: The kinds of post one can write: what each is, and what its text should say.
POST_KINDS = (
    (IDENTIFICATION, 'What the text is', 'What did you find, and how do you know?'),
    (FINDING, 'Something new in it', 'What did you find, and how do you know?'),
    (QUESTION, 'Ask other readers', 'What do you want to know, and what did you check?'),
)
COMMENT = 'comment'
#: What the "Comment or ask" window writes, in its order: icon, name, what it is for, and its text box.
COMMENT_CHOICES = ((COMMENT, 'chat_bubble_outline', 'A comment', 'Beside the manuscript', 'Your comment'),
                   (QUESTION, 'help_outline', 'A question', 'Ask other readers', 'Your question'),
                   (FINDING, 'lightbulb', 'A finding', 'Tell what you found', 'What you found'))

_MONTHS = {
    'en': 'January February March April May June July August September October November December'.split(),
    'he': 'ינואר פברואר מרץ אפריל מאי יוני יולי אוגוסט ספטמבר אוקטובר נובמבר דצמבר'.split(),
}
#: A manuscript named in a comment: ``[[shelfmark:T-S 8J6.1|id:990000...]]``.
SHELFMARK_MENTION_PATTERN = re.compile(r'\[\[shelfmark:([^\]|]+)\|id:([^\]]+)\]\]')
_URL = re.compile(r'https?://[^\s<>"\u05f4]+')
_HEBREW_LETTER, _LATIN_LETTER = re.compile('[\u05d0-\u05ea]'), re.compile('[a-zA-Z]')


def day(value: str, lang: str, long: bool = False) -> str:
    """A date as a reader says it: "19 Nov", with the year when it is not this one; *long*, in full."""
    try:
        at = datetime.fromisoformat((value or '').replace('Z', '+00:00'))
    except ValueError:
        return ''
    lang = 'he' if lang == 'he' else 'en'
    month = _MONTHS[lang][at.month - 1]
    year = f' {at.year}' if long or at.year != datetime.now().year else ''
    if lang == 'he':
        return f'{at.day} ב{month}{year}'
    return f'{at.day} {month if long else month[:3]}{year}'


def direction(text: str) -> str:
    """The direction of what a reader wrote: that of most of its letters. An English note that quotes a
    few lines stays English, and a Hebrew title that opens with a shelfmark is Hebrew."""
    hebrew = len(_HEBREW_LETTER.findall(text or ''))
    return 'rtl' if hebrew > len(_LATIN_LETTER.findall(text or '')) else 'ltr'


def who(author: Author, tr: Tr, anonymous: bool = False) -> str:
    return tr('Anonymous') if anonymous or not author.name else author.name


def answers_text(count: int, question: bool, tr: Tr) -> str:
    if question:
        return tr('1 answer') if count == 1 else tr('{n} answers').format(n=count)
    return tr('1 reply') if count == 1 else tr('{n} replies').format(n=count)


def image_name(place: Place, tr: Tr) -> str:
    """"image 3", or "Volume 2, image 3" where the images are counted anew in each volume."""
    image = f'{tr("image")} {place.page or 1}'
    return f'{tr("Volume")} {place.volume_number}, {image}' if place.volume else image


def kind_word(post: Post, tr: Tr) -> str:
    """What a post is: "Open question", "Answered question", "Finding"…"""
    if post.kind == QUESTION:
        return tr('Open question') if post.open_question else tr('Answered question')
    return tr(KIND_WORDS[post.kind])


# --- what a reader wrote ---------------------------------------------------------------------------

def paragraphs(text: str) -> list:
    """What a reader wrote, a paragraph at a time (each has its own direction)."""
    parts = re.split(r'\n\s*\n', (text or '').replace('\r\n', '\n').strip())
    return [part.strip('\n') for part in parts if part.strip()]


def pieces(line: str) -> list:
    """*line* as ``(text, address, place)`` pieces in their order: an address as it was written, with the
    ``Place`` it opens when it is a manuscript of this site (no shelfmark in it); a ``[[shelfmark:…|id:…]]``
    mention as its place, without an address; and the words between them. Their texts joined are the line."""
    found: list[tuple] = [(m.start(), m.end(), '', Place(m[2].strip(), m[1].strip()))
                          for m in SHELFMARK_MENTION_PATTERN.finditer(line)]
    for m in _URL.finditer(line):
        url = m[0].rstrip('.,;:!?\'"')
        while url.endswith(')') and url.count('(') < url.count(')'):
            url = url[:-1]
        try:
            place = linked_place(url) if urlsplit(url).hostname in OWN_HOSTS else None
        except ValueError:          # not an address after all
            continue
        found.append((m.start(), m.start() + len(url), url, place))
    out, at = [], 0
    for start, end, url, place in sorted(found, key=lambda piece: piece[:2]):
        if start >= at:
            if start > at:
                out.append((line[at:start], '', None))
            out.append((line[start:end], url, place))
            at = end
    return out + ([(line[at:], '', None)] if at < len(line) else [])


def plain(text: str, most: int = 400) -> str:
    """The beginning of what a reader wrote, for a list: one paragraph, addresses left out."""
    text = SHELFMARK_MENTION_PATTERN.sub(lambda m: m[1], text or '')
    text = ' '.join(_URL.sub('', text).split())
    return text if len(text) <= most else text[:most].rsplit(' ', 1)[0] + ' …'


def with_shelfmark(title: str, places: list) -> str:
    """The title as it is posted: the first manuscript's shelfmark before it, unless the title has it."""
    title = ' '.join((title or '').split())
    mark = places[0].shelfmark if places else ''
    if not title or not mark or mark.casefold() in title.casefold():
        return title or mark
    return f'{mark}: {title}'


def citation(post: Post, tr: Tr, lang: str) -> str:
    """How a paper names the post: who, what, where, when, and its address."""
    name = who(post.author, tr, post.anonymous)
    return (f'{name}, "{post.title}", {tr("Dicta Genizah Search, Community")}, {day(post.created_at, lang, long=True)}, '
            f'{SITE}{post.url}')


def notice_headline(notice: Notice, tr: Tr) -> str:
    if notice.kind == ANSWERED:
        return tr('Your question was answered') if notice.post.kind == QUESTION else tr('A reply to your post')
    if notice.kind == ALSO_ANSWERED:
        return tr('Another answer in a discussion you joined')
    if notice.kind == APPROVED:
        return (tr('Your correction was approved') if notice.count == 1
                else tr('{n} of your corrections were approved').format(n=notice.count))
    return (tr('Your correction was not accepted') if notice.count == 1
            else tr('{n} of your corrections were not accepted').format(n=notice.count))


def corrected_images(places: Iterable[Place], tr: Tr) -> str:
    """Which images one manuscript's corrections are on: "image 3", "images 1, 2, 5"; '' when none is known."""
    named = [place for place in places if place.page]
    if len(named) == 1 or any(place.volume for place in named):
        return '; '.join(image_name(place, tr) for place in named)
    return f'{tr("images")} \u2066{", ".join(str(place.page) for place in named)}\u2069' if named else ''


def deletion_note(manuscript: CorrectedManuscript, tr: Tr) -> str:
    """What the question before deleting a manuscript's corrections says of them: how many pages, and how many
    saved versions where a page was saved more than once, for every one of them is deleted."""
    pages, versions = len(manuscript.pages), len(manuscript.versions)
    if versions > pages:
        return tr('Pages of this manuscript corrected by this reader: {n}. Saved versions that will be deleted: '
                  '{versions}. This cannot be undone.').format(n=pages, versions=versions)
    return tr('Pages of this manuscript corrected by this reader: {n}. This cannot be undone.').format(n=pages)


def joined(community: Any) -> list:
    """Joins and puzzles together, newest first."""
    return sorted((*community.joins, *community.puzzles), key=lambda item: item.created_at, reverse=True)


__all__ = ['COMMENT', 'COMMENT_CHOICES', 'JOIN_WORDS', 'KIND_ICONS', 'KIND_WORDS', 'OWN_HOSTS', 'POST_KINDS',
           'SHELFMARK_MENTION_PATTERN', 'SITE', 'answers_text', 'citation', 'corrected_images', 'day', 'deletion_note',
           'direction', 'image_name', 'joined', 'kind_word', 'notice_headline', 'paragraphs', 'pieces', 'plain', 'who',
           'with_shelfmark']
