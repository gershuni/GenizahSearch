# -*- coding: utf-8 -*-
"""Help, one source for both apps and both languages: ``shared/help/*.md``, a file for each topic.

The website draws a page for each topic from it (``web/pages/help.py``); the desktop's ``Help.html`` is
written from it by ``scripts/build_help.py`` and never by hand (``tests/test_help_source.py`` fails when
the two differ). English and Hebrew stand one under the other in the same section, so that a change to
one is seen beside the other.

A file::

    @topic joins
    icon: join_inner
    title: Joins | צירופים
    lead: One sentence, shown on the card and under the title | משפט אחד

    @section puzzle
    title: Fragment Puzzle | פאזל קטעים
    app: web                     only in that app (web or desktop); a topic takes it too
    when: puzzle                 only while all of these are on (SWITCHES); a topic takes it too
    also: old-name               other names links know this section by
    draw: computed               the website draws this part itself, after the text

    @en
    Markdown
    @he
    Markdown

A line that begins with ``@@`` is a note to who edits the file. In the text:

- ``[[web]] ... [[/web]]`` and ``[[desktop]] ... [[/desktop]]``: for that app only.
- ``[[if gap_tool]] ... [[/if gap_tool]]``: only while it is on. In both, either a part of one line, or whole
  lines from the start of one to the end of another.
- ``{{options:regex,search_mode}}``: what shared/option_help.py says of these options, as a list.
- ``{{ltr:‹}}``: read left to right, inside a Hebrew line (keys such as Ctrl+/ are, by themselves).
- ``{{name}}``: text the app fills in (``SLOTS``).
- ``[words](#puzzle)``: a link to a section or a topic, by its name.
- ``![What it shows](picture:puzzle)``, on a line of its own: a picture of the screen, each app's in each language
  (``PICTURES``; ``scripts/build_help_pictures.py`` and ``build_help_pictures_desktop.py`` take them).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Callable, Iterable, Optional

from shared import option_help

FOLDER = Path(__file__).with_name('help')
PICTURES = FOLDER / 'pictures'
LANGUAGES = ('en', 'he')
APPS = ('web', 'desktop')
#: What a part of the text can wait for. Each app says which are on.
SWITCHES = ('atlas', 'catalog', 'discovery', 'editions', 'gap_tool', 'image_scale', 'passage', 'puzzle',
            'reading_differences', 'readings', 'shelf', 'witnesses', 'word_places')
#: What an app writes into the text itself.
SLOTS = ('dictionaries', 'readings_credit')
#: What the website draws itself (web/pages/help.py).
DRAWN = ('computed', 'confidence')

_KEYS = {'title', 'lead', 'icon', 'app', 'when', 'also', 'draw'}
_SLOT = re.compile(r'\{\{([a-z_]+)(?::([^{}]*))?\}\}')
#: Keys and A− / A+: in a Hebrew line the sign at their end would go to the other side.
_KEYS_LTR = re.compile(r'(?<![\w\u2066])(?:(?:Ctrl|Alt|Shift)(?:\+(?:Ctrl|Alt|Shift))*\+(?:[A-Za-z0-9]+|[^\w\s*])|A[−+](?!\w))')
_LINK = re.compile(r'\]\(#([a-z0-9-]+)\)')
_PICTURE = re.compile(r'!\[([^\]]*)\]\(picture:([a-z]+)\)')


class HelpSourceError(ValueError):
    """A mistake in a file of ``shared/help``."""


@dataclass
class _Head:
    name: str
    title: dict = field(default_factory=dict)
    lead: dict = field(default_factory=dict)
    icon: str = ''
    app: str = ''
    when: tuple = ()
    also: tuple = ()
    draw: str = ''

    def shown(self, app: str, on: Callable[[str], bool]) -> bool:
        return self.app in ('', app) and all(on(name) for name in self.when)


@dataclass
class Section(_Head):
    text: dict = field(default_factory=dict)


@dataclass
class Topic(_Head):
    sections: list = field(default_factory=list)


@dataclass(frozen=True)
class Part:
    """A section as one app shows it in one language."""
    anchor: str
    title: str
    text: str                    # Markdown
    also: tuple = ()
    when: tuple = ()
    draw: str = ''


@dataclass(frozen=True)
class Page:
    """A topic as one app shows it in one language."""
    slug: str
    icon: str
    title: str
    lead: str
    parts: tuple
    when: tuple = ()


def parse(text: str, name: str = '') -> Topic:
    topic: Optional[Topic] = None
    head: Optional[_Head] = None
    lang, lines = '', []

    def fail(why: str):
        raise HelpSourceError(f'{name}: {why}')

    def end_text():
        nonlocal lang, lines
        if lang:
            head.text[lang] = '\n'.join(lines).strip('\n')
        lang, lines = '', []

    for line in text.replace('\r\n', '\n').split('\n'):
        if line.startswith('@@'):
            continue
        if line.startswith('@'):
            word, _, rest = line[1:].partition(' ')
            if word in LANGUAGES and isinstance(head, Section):
                end_text()
                lang = word
                if lang in head.text:
                    fail(f'{head.name} has two {lang} texts')
            elif word == 'topic' and topic is None:
                head = topic = Topic(rest.strip())
            elif word == 'section' and topic is not None:
                end_text()
                head = Section(rest.strip())
                topic.sections.append(head)
            else:
                fail(f'cannot read "{line}"')
        elif lang:
            lines.append(line)
        elif line.strip():
            key, _, value = line.partition(':')
            value = value.strip()
            if head is None or key not in _KEYS:
                fail(f'cannot read "{line}"')
            if key in ('title', 'lead'):
                both = [side.strip() for side in value.split(' | ')]
                if len(both) != 2 or not all(both):
                    fail(f'{head.name}: "{key}" needs English | Hebrew')
                setattr(head, key, dict(zip(LANGUAGES, both)))
            else:
                setattr(head, key, tuple(value.split()) if key in ('when', 'also') else value)
    end_text()
    if topic is None:
        fail('no @topic')
    return topic


@lru_cache(maxsize=1)
def source() -> tuple:
    """Every topic, in the order of the files' names."""
    return tuple(parse(path.read_text(encoding='utf-8'), path.name) for path in sorted(FOLDER.glob('*.md')))


def _take(text: str, tag: str, keep: bool) -> str:
    """*text* with the ``[[tag]]`` blocks opened (*keep*) or taken out, whole lines with their ends."""
    opened, closed = re.escape(f'[[{tag}]]'), re.escape(f'[[/{tag}]]')
    inner = r'((?:(?!\[\[/?' + re.escape(tag) + r'\]\]).)*)'
    whole = re.compile(rf'^{opened}\n?{inner}{closed}[ \t]*(?:\n|\Z)', re.M | re.S)
    part = re.compile(rf'{opened}{inner}{closed}', re.S)

    def lines(found):
        body = found.group(1)
        return (body if body.endswith('\n') else body + '\n') if keep else ''
    return part.sub(r'\1' if keep else '', whole.sub(lines, text))


def _of_app(text: str, app: str) -> str:
    for other in APPS:
        text = _take(text, other, other == app)
    return text


def _resolve(text: str, app: str, on: Callable[[str], bool], tr: Callable[[str], str],
             offered: Callable[[str], Optional[list]], slots: dict) -> str:
    for name in SWITCHES:
        text = _take(text, f'if {name}', on(name))

    def slot(found):
        name, value = found.group(1), found.group(2)
        if name == 'ltr':
            return f'\u2066{value}\u2069'
        if name == 'options':
            return '\n'.join(option_help.help_markdown((key,), app, tr, offered(key)) for key in value.split(','))
        return slots.get(name, '')
    text = _SLOT.sub(slot, text)
    return re.sub(r'\n{3,}', '\n\n', text).strip('\n')


def pages(app: str, lang: str, on: Callable[[str], bool], tr: Callable[[str], str], *,
          offered: Callable[[str], Optional[list]] = lambda _key: None, slots: Optional[dict] = None,
          link: Optional[Callable[[str], str]] = None, mark: Callable[[str], str] = lambda text: text,
          picture: Callable[[Path, str], str] = lambda _file, _shows: '') -> list:
    """Help as *app* shows it in *lang*, a ``Page`` for each topic it has.

    ``on(name)``: is this one of ``SWITCHES`` on now. ``tr``: an English text of ``option_help`` in *lang*.
    ``offered(key)``: the choices of an option this site has now, None for all. ``link(name)``: the address of a
    section or a topic; without it links stay ``#name``. ``picture(file, what it shows)``: how the app draws one; one whose
    file is not there is left out, and the text stands without it. ``mark``: done to each text once it has this app's
    parts alone, before the switches are read."""
    def draw(found) -> str:
        file = PICTURES / f'{app}-{found.group(2)}-{lang}.jpg'
        return picture(file, found.group(1)) if file.is_file() else ''

    out = []
    for topic in source():
        if not topic.shown(app, on):
            continue
        parts = []
        for section in topic.sections:
            if not section.shown(app, on):
                continue
            text = _resolve(mark(_of_app(section.text.get(lang, ''), app)), app, on, tr, offered, slots or {})
            if lang == 'he':
                text = _KEYS_LTR.sub('\u2066\\g<0>\u2069', text)
            if link:
                text = _LINK.sub(lambda found: f']({link(found.group(1))})', text)
            text = _PICTURE.sub(draw, text)
            if text or section.draw:
                parts.append(Part(section.name, section.title[lang], text, section.also, section.when, section.draw))
        if parts:
            out.append(Page(topic.name, topic.icon, topic.title[lang], topic.lead[lang], tuple(parts), topic.when))
    return out


@lru_cache(maxsize=2)
def where(app: str) -> dict:
    """The topic each name leads to: a topic's own, its sections' and their other names. Whatever is on."""
    found = {}
    for topic in source():
        if topic.app not in ('', app):
            continue
        for section in topic.sections:
            if section.app in ('', app):
                found.update({name: topic.name for name in (section.name, *section.also)})
        found[topic.name] = topic.name
    return found


def plain(text: str) -> str:
    """Markdown as plain words, for finding in it. What a picture shows is not among them."""
    text = re.sub(r'<img\b[^>]*>', '', text)
    text = _LINK.sub(']', text)
    text = re.sub(r'\]\([^)]*\)', ']', text)
    text = re.sub(r'<[^>]+>|\\?\||^\s*[-#]+ ', ' ', text, flags=re.M)
    text = re.sub(r'[*`>\[\]\\]', '', text)
    return ' '.join(text.split())


def find(shown: Iterable[Page], words: str, limit: int = 30) -> list:
    """The sections of *shown* with every one of *words*, those with one in their title first:
    ``(page, part, the text around the first)``. Of a section the site draws itself, its opening: a sentence of
    its own may say more alone than it does there."""
    wanted = [word for word in words.casefold().split() if word]
    if not wanted:
        return []
    hits = []
    for page in shown:
        for part in page.parts:
            text, title = plain(part.text), part.title.casefold()
            whole = f'{title} {text.casefold()}'
            if not all(word in whole for word in wanted):
                continue
            at = 0 if part.draw else min((text.casefold().find(word) for word in wanted if word in text.casefold()),
                                         default=0)
            start = text.rfind(' ', 0, max(0, at - 60)) + 1 if at > 60 else 0
            around = ('… ' if start else '') + text[start:start + 200].rsplit(' ', 1)[0]
            hits.append((not any(word in title for word in wanted), page, part, around))
    hits.sort(key=lambda hit: hit[0])
    return [hit[1:] for hit in hits[:limit]]
