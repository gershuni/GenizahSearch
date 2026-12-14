# -*- coding: utf-8 -*-
"""Whether a plain manuscript page may be indexed by search engines (2026-12-05).

The plain record page (``/manuscript/<sys_id>``, web/record_page.py) and the whole
manuscript's text (``/manuscript/<sys_id>/text``, web/manuscript_text_page.py) may be indexed
when every source the page shows is credited on it in a reasonable way: the source's name and a
link to it, and its licence where the repository records one. This module decides that,
fail-closed, and nothing else on the site does:

- **The switch,** ``MANUSCRIPT_INDEXING_ENABLED`` (web/feature_flags.py), in three states. Off
  (the default): every plain page keeps its head (``noindex``, canonical to Browse), and
  robots.txt, llms.txt and the sitemap say what they said before, byte for byte. On: what follows.
  ``withdraw``: the only way back from on. robots.txt keeps its widest opened form (every plain
  page but one page's own page), whatever the sources hold by then, so a crawler can still fetch
  every page that was open and read the noindex every page now says; the sitemap lists none.
  Going straight from on to off would forbid crawlers the pages before they had read that
  noindex, and what they indexed would stay in their index. Stay in ``withdraw`` until the
  search engines' own reports show the plain pages gone; only then set it off.
- **The sources** (``SOURCES``): every source a plain page can show, each with its ``Credit``:
  the name the page gives it (and the name the Hebrew interface has), the address the credit
  links (a prefix: the record's own address there counts), the licence where the repository
  records one (only the MiDRASH automatic transcriptions': CC BY 4.0, with their citation), and
  where the repository names the source. ``exclude`` (false for every source) keeps every page
  that shows the source noindex, while robots.txt stays as it was so crawlers can read that:
  it is how a source is withdrawn, never by deleting its entry.
- **The page** (``decide``): indexable only when the switch is on, every part of the page was
  read, the whole text's page shows at least one text and held none back for the caller's
  limits, every source the page shows has an entry and is not excluded, and each one's credit
  is shown where it belongs (``Placement``): beside each text it covers, before that text, in
  the text's own block (a scholarly text's ``<article>``; the automatic transcriptions'
  ``<section>``, which credits them once above them), and on the record in the section that
  shows the source. Shown means the source's name (and every further phrase its credit asks
  for) in the visible text of the attribution there, its address linked inside it, and its
  licence named and linked there where one is recorded. The attribution is what the renderers
  mark ``class="credit"`` (web/record_page.py, web/transcription_page.py): the source material
  around it (a catalogue title, a bibliography entry, a text's place or the fragments it names)
  never counts, whatever words it holds. Visible leaves out what a reader is not shown
  (``script``, ``style``, ``template``, ``noscript``, an element marked ``hidden``,
  ``aria-hidden="true"``, ``display:none`` or ``visibility:hidden``), inside the attribution as
  anywhere, and every text block itself (``class="text"``): a transcription that quotes a
  credit is not a credit. Any other page keeps today's head.
- **A page cut short** (``Decision.retryable``): with the switch on, a page that would be
  indexable but for a part not read or a text held back for the caller's limits is not answered
  to a search engine (``is_search_engine``) with a partial page marked noindex, which would tell
  it to drop the page: the record says 503 and the whole text 429, each with Retry-After. A
  person, and any fetcher that is not a search engine, gets the partial page as before.
- **The site** (``robots_stage``): with the switch on, ``all`` while every source has its entry:
  robots.txt opens the records and the whole texts to every crawler, one page's own page stays
  closed. Without an entry for the shelfmark and system number, or for every source of text,
  ``closed``; without one for NLI's catalogue data, which every record shows, ``texts`` (``Allow:
  /manuscript/*/text`` inside ``Disallow: /manuscript``). The sitemap lists what robots.txt opens.
- **The records replace Browse in the sitemap** (``records_cover``, 2026-12-14): with both
  listed, search engines fetched Browse (a whole interactive page each) far more than the
  plain record. So each released records file takes the Browse files of the same manuscripts
  out of the sitemap index: a records file holds 40,000 manuscripts and a Browse file 20,000,
  in the same sorted order, so a records file takes out two Browse files (the last records
  file, whatever Browse files are left). While that holds, each manuscript is listed once, by
  its record or by Browse. Only while a record may be indexed (``all``, NLI's catalogue data
  not excluded) and both lists hold the same manuscripts; otherwise the index lists every
  Browse file, as before. Browse itself is unchanged: indexable, canonical to itself, its
  files still served.

An indexable page says ``noarchive`` in its robots meta tag and its X-Robots-Tag header (no
``noindex``) and is canonical to itself; ``Cache-Control: no-store`` stays, since every request
is still counted against the caller's limits. One page's own page
(``/manuscript/<sys_id>/page/<uid>``) is never indexed: the whole text's page has its texts.
The shelfmark lookup and the guessed addresses stay ``noindex``. The archive crawlers stay
refused /manuscript (web/crawler_visibility.py). No transcription text enters a page's head.
"""
from __future__ import annotations

import gzip
import os
import re
import threading
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Optional

from fastapi import Request

from shared.export_utils import (
    MIDRASH_CITATION_LINE,
    MIDRASH_DATA_SOURCE_LINE,
    MIDRASH_LICENCE_NAME,
    MIDRASH_LICENCE_URL,
)

SITE_URL = 'https://genizahsearch.com'
#: What a plain page that is not indexable says (web/record_page.py::NOINDEX), and what an
#: indexable one says instead.
NOINDEX = 'noindex, noarchive'
INDEXABLE_ROBOTS = 'noarchive'
#: robots.txt's rules for the plain pages once they open (RFC 9309 wildcards; the longest
#: matching rule wins, so the Allow beats ``Disallow: /manuscript`` for a whole text).
TEXT_PAGES_RULE = '/manuscript/*/text'
PAGE_PAGES_RULE = '/manuscript/*/page/'
#: The sitemap's chunk size, as the /browse sitemap's (web/sitemap_cache.py).
SITEMAP_CHUNK = 40000
SITEMAP_CHUNKS_ENV = 'MANUSCRIPT_SITEMAP_CHUNKS'
MIDRASH_DOI_URL = 'https://doi.org/10.5281/zenodo.17734473'
#: The sources' own sites, as the home page and the About page link them.
NLI_URL = 'https://www.nli.org.il/'
FGP_URL = 'https://fjms.genizah.org/'
PGP_URL = 'https://geniza.princeton.edu/'
BODLEIAN_URL = 'https://hebrew.bodleian.ox.ac.uk/'   # shared/metadata_manager.py::OXFORD_GENIZAH_FRAGMENTS_URL

# ---------------------------------------------------------------- the sources

IDENTIFIERS = 'identifiers'
NLI_CATALOGUE = 'nli_catalogue'
FJMS_CATALOGUE = 'fjms_catalogue'
PGP_DOCUMENT = 'pgp_document'
PGP_EDITIONS = 'pgp_editions'
FGP_EDITIONS = 'fgp_editions'
MIDRASH = 'midrash'
BODLEIAN_CATALOGUE = 'bodleian_catalogue'
NLI_CROSSREF = 'nli_crossref'

#: The source every plain page shows: the record's identification, the whole text's heading.
ALWAYS_SHOWN = (IDENTIFIERS,)
#: The source every record shows beside it: the rest of its identification.
RECORD_ALWAYS_SHOWN = (IDENTIFIERS, NLI_CATALOGUE)
#: The sources of the texts the whole text's page shows.
TEXT_SOURCES = (PGP_EDITIONS, FGP_EDITIONS, MIDRASH)


@dataclass(frozen=True)
class Credit:
    """How a page credits a source: its name and address, its licence where one is recorded."""
    #: The name the page gives the source (English: the plain pages are English).
    name: str
    #: The address the credit links: an ``<a href>`` that begins with it (the source's own
    #: record of the manuscript counts).
    link: str
    #: Where the repository names the source and links it.
    recorded: str
    #: The name the Hebrew interface gives it, where it has one.
    name_he: str = ''
    #: The licence, where the repository records one: named ("Licence: <licence>") and linked.
    licence: str = ''
    licence_url: str = ''
    #: Further phrases the credit must show (the MiDRASH citation, cited as published).
    phrases: tuple = ()
    #: Keeps every page that shows the source noindex; robots.txt stays as it was.
    exclude: bool = False


@dataclass(frozen=True)
class Source:
    key: str
    name: str
    shown: str                 # what of it the plain pages show
    credit: Optional[Credit]   # None: no entry, and a page that shows it is never indexable


_NLI = dict(name='National Library of Israel', link=NLI_URL,
            name_he='\u05d4\u05e1\u05e4\u05e8\u05d9\u05d9\u05d4 \u05d4\u05dc\u05d0\u05d5\u05de\u05d9\u05ea')
_FGP = dict(name='Friedberg Genizah Project', link=FGP_URL,
            name_he='\u05e4\u05e8\u05d5\u05d9\u05e7\u05d8 \u05d4\u05d2\u05e0\u05d9\u05d6\u05d4 '
                    '\u05e9\u05dc \u05e4\u05e8\u05d9\u05d3\u05d1\u05e8\u05d2')
_PGP = dict(name='Princeton Geniza Project', link=PGP_URL,
            name_he='\u05e4\u05e8\u05d5\u05d9\u05e7\u05d8 \u05d4\u05d2\u05e0\u05d9\u05d6\u05d4 '
                    '\u05e9\u05dc \u05e4\u05e8\u05d9\u05e0\u05e1\u05d8\u05d5\u05df')
_NLI_LINE = ('web/record_page.py::NLI_CATALOGUE_LINE with the manuscript\'s record in Ktiv '
             '(shared/fragment_details.py::ktiv_url); web/services.py names NLI in both languages')

SOURCES = {source.key: source for source in (
    Source(IDENTIFIERS, 'The shelfmark and system number',
           'both pages: the heading and the identification (libraries.csv)',
           Credit(recorded=_NLI_LINE, **_NLI)),
    Source(NLI_CATALOGUE, "The National Library of Israel's catalogue data",
           'the record: title, other call numbers, library (libraries.csv)',
           Credit(recorded=_NLI_LINE, **_NLI)),
    Source(FJMS_CATALOGUE, 'The FJMS catalogue data',
           'the record: domains, catalogue records, descriptions, full catalogue texts, catalogue '
           'references, bibliography (fist_data/fjms_enrichment.db)',
           Credit(recorded=('web/record_page.py::FGP_CATALOGUE_LINE; web/pages/home.py and '
                            'web/pages/about.py link the project'), **_FGP)),
    Source(PGP_DOCUMENT, "The Princeton Geniza Project's document data",
           "the record: the document's type, dates and description (pgp_data/pgp.db)",
           Credit(recorded='web/pages/home.py, web/pages/about.py, README.md "Credits & Data"', **_PGP)),
    Source(PGP_EDITIONS, "The Princeton Geniza Project's editions and translations",
           'the whole text: their texts; the record: their credit lines (pgp_data/pgp.db)',
           Credit(recorded=('shared/transcription_credits.py (the scholar and the document\'s PGP '
                            'address); web/pages/home.py'), **_PGP)),
    # shared/fgp_service.py::FGP_ATTRIBUTION: its exact credit and licensing text is not settled.
    Source(FGP_EDITIONS, "The Friedberg Genizah Project's editions and translations",
           'the whole text: their texts; the record: their credit lines '
           '(fgp_data/fgp_transcriptions.db)',
           Credit(recorded=('shared/fgp_service.py::FGP_ATTRIBUTION and each text\'s own credit; '
                            'web/pages/home.py links the project'), **_FGP)),
    Source(MIDRASH, 'The MiDRASH automatic transcriptions',
           "the whole text: each page's text; the record: their credit (the search index)",
           Credit(name='MiDRASH', link=MIDRASH_DOI_URL,
                  name_he='\u05de\u05d3\u05e8\u05e9',
                  licence=MIDRASH_LICENCE_NAME, licence_url=MIDRASH_LICENCE_URL,
                  phrases=(MIDRASH_DATA_SOURCE_LINE, MIDRASH_CITATION_LINE),
                  recorded=('CC BY 4.0, credited with their citation: web/pages/help.py ("Citation '
                            'Requirement"), web/pages/home.py, desktop/settings_dialogs.py; the '
                            'citation rows are shared/export_utils.py::MIDRASH_CREDIT_LINES'))),
    Source(BODLEIAN_CATALOGUE, "The Bodleian Libraries' catalogue of its Genizah fragments",
           "the record of an Oxford leaf: its part's title, contents, languages and provenance "
           '(oxford_full_db.json)',
           Credit(name='Bodleian Libraries', link=BODLEIAN_URL,
                  name_he='\u05e1\u05e4\u05e8\u05d9\u05d5\u05ea \u05d4\u05d1\u05d5\u05d3\u05dc\u05d9\u05d0\u05e0\u05d4',
                  recorded=('shared/metadata_manager.py::OXFORD_GENIZAH_FRAGMENTS_URL and '
                            'OXFORD_IMAGE_CREDIT_EN (its images); web/services.py names it in Hebrew'))),
    Source(NLI_CROSSREF, "The National Library of Israel's image cross-reference",
           'the record: the labels of the images recorded (nli_data/nli_crossref.db)',
           Credit(recorded=_NLI_LINE, **_NLI)),
)}


#: The credits as the pages render them, fixed at import: what a page writes never depends on
#: the registry a check reads (tests change SOURCES to see a page judged against another).
CREDITS = {key: source.credit for key, source in SOURCES.items()}


def opened(key: str) -> bool:
    """Whether the source has an entry (excluded or not): what robots.txt follows, so that
    excluding a source never forbids crawlers the pages it covered."""
    source = SOURCES.get(key)
    return source is not None and source.credit is not None


def allowed(key: str) -> bool:
    """Whether a page may show the source and be indexed: an entry, not excluded."""
    return opened(key) and not SOURCES[key].credit.exclude


def excluded_sources() -> list:
    """The sources marked excluded, in SOURCES order: a page that shows any is never indexable."""
    return [source for source in SOURCES.values() if source.credit is not None and source.credit.exclude]


# ---------------------------------------------------------------- the switch and the site

def mode() -> str:
    """The switch: 'off', 'on' or 'withdraw' (web/feature_flags.py::manuscript_indexing_mode)."""
    from web import feature_flags
    found = getattr(feature_flags, 'MANUSCRIPT_INDEXING_MODE', 'off')
    return found if found in ('on', 'withdraw') else 'off'


def switch_on() -> bool:
    return mode() == 'on'


def robots_open() -> bool:
    """Whether the switch is on and a plain page could be indexable: an entry (excluded or not,
    ``opened``) for the source every page shows and for a source of text."""
    return (switch_on() and all(opened(key) for key in ALWAYS_SHOWN)
            and any(opened(key) for key in TEXT_SOURCES))


def robots_stage() -> str:
    """'closed' (no plain page can pass), 'texts' (only a whole text can: a record always
    shows NLI's catalogue data), 'all', or 'withdraw' (robots.txt as wide as 'all', every page
    noindex, no sitemap)."""
    if mode() == 'withdraw':
        return 'withdraw'
    if not robots_open():
        return 'closed'
    return 'all' if all(opened(key) for key in RECORD_ALWAYS_SHOWN) else 'texts'


def general_record_lines(record_path: str) -> str:
    """robots.txt's lines for /manuscript in the group every crawler reads, by stage."""
    stage = robots_stage()
    if stage == 'texts':
        return f'Disallow: {record_path}\nAllow: {TEXT_PAGES_RULE}\n'
    if stage in ('all', 'withdraw'):
        return f'Disallow: {PAGE_PAGES_RULE}\n'
    return f'Disallow: {record_path}\n'


def llms_robots_lines() -> str:
    """llms.txt's sentence on robots.txt, as robots.txt has it."""
    stage = robots_stage()
    if stage == 'texts':
        return ("- robots.txt closes user-account and admin paths and /api/ to crawlers. It opens\n"
                "  each manuscript's whole text (/manuscript/<sys_id>/text) to every crawler, and\n"
                "  the rest of /manuscript only to fetchers that act on a person's request.\n")
    if stage == 'withdraw':
        return ("- robots.txt closes user-account and admin paths and /api/ to crawlers. It opens\n"
                "  /manuscript to every crawler except one page's own page\n"
                "  (/manuscript/<sys_id>/page/<uid>), so that crawlers can read that every page\n"
                "  under it now asks not to be indexed (noindex).\n")
    if stage == 'all':
        return ("- robots.txt closes user-account and admin paths and /api/ to crawlers. It opens\n"
                "  /manuscript to every crawler except one page's own page\n"
                "  (/manuscript/<sys_id>/page/<uid>), which only fetchers that act on a person's\n"
                "  request may read.\n")
    return ("- robots.txt closes user-account and admin paths and /api/ to crawlers, and\n"
            "  opens /manuscript only to fetchers that act on a person's request.\n")


# ---------------------------------------------------------------- the served HTML

_VOID = frozenset({'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta',
                   'source', 'track', 'wbr'})
_HIDDEN = frozenset({'script', 'style', 'head', 'template', 'noscript'})
_HIDDEN_STYLE = re.compile(r'(?:^|;)\s*(?:display\s*:\s*none|visibility\s*:\s*hidden)\s*(?:;|$|!)', re.I)


def _unseen(node) -> bool:
    """An element a reader is not shown, or a text block (a transcription is not a credit)."""
    attrs = node.attrs
    return (node.tag in _HIDDEN or 'hidden' in attrs
            or (attrs.get('aria-hidden') or '').strip().lower() == 'true'
            or bool(_HIDDEN_STYLE.search(attrs.get('style') or ''))
            or 'text' in (attrs.get('class') or '').split())


class _Node:
    __slots__ = ('tag', 'attrs', 'parent', 'children')

    def __init__(self, tag, attrs, parent):
        self.tag, self.attrs, self.parent, self.children = tag, attrs, parent, []


class _Tree(HTMLParser):
    """The page's elements, as a tree: enough to find a text's block and what precedes it."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = _Node('#root', {}, None)
        self._open = self.root
        self.ids = {}

    def handle_starttag(self, tag, attrs):
        node = _Node(tag, dict(attrs), self._open)
        self._open.children.append(node)
        element_id = node.attrs.get('id')
        if element_id and element_id not in self.ids:
            self.ids[element_id] = node
        if tag not in _VOID:
            self._open = node

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in _VOID:
            self._open = self._open.parent

    def handle_endtag(self, tag):
        node = self._open
        while node is not self.root and node.tag != tag:
            node = node.parent
        if node is not self.root:   # an end tag with no start is left alone
            self._open = node.parent

    def handle_data(self, data):
        self._open.children.append(data)


def _squeeze(text: str) -> str:
    return re.sub(r'\s+', ' ', text).strip()


#: The class the renderers give every credit they write: only text inside it is attribution.
CREDIT_CLASS = 'credit'


def _is_credit(node) -> bool:
    return CREDIT_CLASS in (node.attrs.get('class') or '').split()


def _visible(node, stop=None) -> tuple:
    """(the visible text of the attributions in *node*, the addresses linked inside them), up
    to *stop* (a descendant) when given; and whether *stop* was reached. Text and links outside
    an element marked ``class="credit"`` are the page's material, not its credit."""
    parts, links = [], set()

    def walk(current, in_credit) -> bool:
        if current is stop:
            return True
        if isinstance(current, str):
            if in_credit:
                parts.append(current)
            return False
        if _unseen(current):
            return False
        in_credit = in_credit or _is_credit(current)
        if in_credit and current.tag == 'a' and current.attrs.get('href'):
            links.add(current.attrs['href'])
        return any(walk(child, in_credit) for child in current.children)

    reached = walk(node, False)
    return _squeeze(' '.join(parts)), links, reached


def parse(body_html: str) -> _Tree:
    tree = _Tree()
    tree.feed(body_html or '')
    tree.close()
    return tree


def credit_shown(credit: Credit, text: str, links: set) -> bool:
    """Whether the attribution's visible *text* and linked *links* credit the source: its name
    and every further phrase, an address beginning with its link, and its licence named and
    linked where one is recorded."""
    phrases = [credit.name, *credit.phrases] + ([f'Licence: {credit.licence}'] if credit.licence else [])
    return (all(_squeeze(phrase) in text for phrase in phrases)
            and any(address.startswith(credit.link) for address in links)
            and (not credit.licence_url or credit.licence_url in links))


@dataclass(frozen=True)
class Placement:
    """Where a source's credit must be shown on a page.

    *element*: the element's id (a text's block, or a section of the record), None for the
    whole page. *within*: ``'self'``, the element holds the credit; ``'article'`` or
    ``'section'``, the nearest such element around it holds the credit before it (a text is
    credited above it, in its own block). *optional*: an element the page may not have."""
    source: str
    element: Optional[str]
    within: str = 'self'
    optional: bool = False


def placement_shown(tree: _Tree, placement: Placement) -> bool:
    credit = SOURCES[placement.source].credit
    if placement.element is None:
        node = tree.root
    else:
        node = tree.ids.get(placement.element)
        if node is None:
            return placement.optional
    if placement.within == 'self':
        text, links, _ = _visible(node)
        return credit_shown(credit, text, links)
    block = node.parent
    while block is not None and block.tag != placement.within:
        block = block.parent
    if block is None:
        return False
    text, links, reached = _visible(block, stop=node)
    return reached and credit_shown(credit, text, links)


@dataclass
class Decision:
    indexable: bool
    #: Why not, in words; empty when indexable.
    reasons: list = field(default_factory=list)
    #: The sources shown that have no entry, those marked excluded, and those whose credit is
    #: not shown where it belongs.
    missing: list = field(default_factory=list)
    excluded: list = field(default_factory=list)
    uncredited: list = field(default_factory=list)
    #: Indexable but for a part not read or a text held back: a search engine is asked to come
    #: back rather than shown the cut page (``is_search_engine``).
    retryable: bool = False


def decide(shown, body_html: str, *, complete: bool, placements=(), texts: Optional[int] = None) -> Decision:
    """Whether a page that shows the sources *shown* (keys of SOURCES) and serves *body_html*
    may be indexed. *placements*: where each source's credit belongs on it; a source shown with
    none is not credited. *complete*: every part was read and nothing was held
    back; *texts*: on the whole text's page, how many texts it shows (None on the record)."""
    shown = sorted(set(shown))
    if not switch_on():
        return Decision(False, [_SWITCH_REASON[mode()]])   # nothing parsed while it is not on
    reasons = []
    if texts is not None and texts < 1:
        reasons.append('no text is shown')
    missing = [key for key in shown if not opened(key)]
    if missing:
        reasons.append('no entry: ' + ', '.join(missing))
    excluded = [key for key in shown if opened(key) and not allowed(key)]
    if excluded:
        reasons.append('excluded: ' + ', '.join(excluded))
    tree = parse(body_html)
    uncredited = []
    for key in shown:
        if not allowed(key):
            continue
        mine = [placement for placement in placements if placement.source == key]
        if not mine or not all(placement_shown(tree, placement) for placement in mine):
            uncredited.append(key)
    if uncredited:
        reasons.append('credit not shown where it belongs: ' + ', '.join(uncredited))
    retryable = not complete and not reasons
    if not complete:
        reasons.append('a part was not read, or a text was held back')
    return Decision(not reasons, reasons, missing, excluded, uncredited, retryable)


_SWITCH_REASON = {'off': 'the switch is off', 'withdraw': 'indexing is being withdrawn'}

#: The search engines whose crawlers index pages, by a token of their User-Agent (lowercase).
#: Only used to choose a retry status over a cut page; a fetcher that claims one of these gets
#: less, never more.
SEARCH_ENGINE_TOKENS = ('googlebot', 'bingbot', 'applebot', 'duckduckbot', 'yandexbot',
                        'baiduspider', 'slurp', 'seznambot')


def is_search_engine(user_agent: Optional[str]) -> bool:
    ua = (user_agent or '')[:512].lower()
    return any(token in ua for token in SEARCH_ENGINE_TOKENS)


def canonical(decision: Decision, own_path: str, browse_path: str) -> str:
    """An indexable page is canonical to itself; any other to Browse, as before."""
    return SITE_URL + (own_path if decision.indexable else browse_path)


# ---------------------------------------------------------------- the two pages

def _filled(part) -> bool:
    """A part that was read and has something to show. A catalogue detail with only empty
    lists shows nothing from the catalogue."""
    if part is None or not part.read or not part.value:
        return False
    if isinstance(part.value, dict):
        return any(bool(value) for value in part.value.values())
    return True


#: The record's parts (shared/manuscript_record.py::PART_NAMES): the source each shows and the
#: sections of web/record_page.py::render_record that show it, the optional ones last. The
#: holding libraries' and NLI's links are addresses, not text, and are not counted.
_RECORD_PARTS = {
    'domains': (FJMS_CATALOGUE, ('domains',), ()),
    'catalogue': (FJMS_CATALOGUE, ('catalogue',), ('descriptions', 'full-texts')),
    'catalogue_refs': (FJMS_CATALOGUE, ('catalogue-references',), ()),
    'bibliography': (FJMS_CATALOGUE, ('bibliography',), ()),
    'document': (PGP_DOCUMENT, ('document',), ()),
    'pgp_editions': (PGP_EDITIONS, ('editions',), ()),
    'fgp_editions': (FGP_EDITIONS, ('editions',), ()),
    'pages': (MIDRASH, ('pages',), ()),
    'images': (NLI_CROSSREF, ('images',), ()),
    'oxford_part': (BODLEIAN_CATALOGUE, ('oxford-part',), ()),
}


def record_sources(record) -> tuple:
    """(the sources a record page shows, where each one's credit belongs). Its identification
    always shows the shelfmark, system number, title and library; a part counts once it has
    something to show. A part this map does not know counts as a source with no entry."""
    shown = set(RECORD_ALWAYS_SHOWN)
    placements = [Placement(key, 'identification') for key in RECORD_ALWAYS_SHOWN]
    for name, part in record.parts.items():
        if name == 'library_links' or not _filled(part):
            continue
        if name not in _RECORD_PARTS:
            shown.add('unknown part: ' + name)
            continue
        source, sections, optional = _RECORD_PARTS[name]
        shown.add(source)
        placements.extend(Placement(source, section) for section in sections)
        placements.extend(Placement(source, section, optional=True) for section in optional)
    return shown, placements


def for_record(record, body_html: str) -> Decision:
    if not switch_on():
        return Decision(False, [_SWITCH_REASON[mode()]])
    shown, placements = record_sources(record)
    return decide(shown, body_html, complete=record.complete, placements=placements)


def for_whole_text(body_html: str, versions, pages, texts: dict, *, start: int, paid=None) -> Decision:
    """The whole text's page as web/manuscript_text_page.py::render_text drew it: the texts
    shown are the paid window's, each credited in its own block (a scholarly text in its
    article, the automatic transcriptions once above them in their section), and a window
    that stopped early held texts back."""
    if not switch_on():
        return Decision(False, [_SWITCH_REASON[mode()]])
    from web.manuscript_text_page import paid_window, window
    from web.transcription_page import text_id
    full_end, _, _ = window(versions, pages, start)
    end, shown_versions, shown_pages = paid_window(versions, pages, texts, start, paid)
    shown = set(ALWAYS_SHOWN)
    placements = [Placement(key, None) for key in ALWAYS_SHOWN]
    for version in shown_versions:
        source = {'pgp': PGP_EDITIONS, 'fgp': FGP_EDITIONS}.get(version.provider,
                                                                'unknown provider: ' + str(version.provider))
        shown.add(source)
        placements.append(Placement(source, text_id(version), 'article'))
    page_texts = [page for page in shown_pages if texts.get(page['uid'])]
    for page in page_texts:
        shown.add(MIDRASH)
        placements.append(Placement(MIDRASH, 'text-' + page['uid'], 'section'))
    return decide(shown, body_html, complete=end == full_end, placements=placements,
                  texts=len(shown_versions) + len(page_texts))


# ---------------------------------------------------------------- the sitemap

def sitemap_chunks_released() -> int:
    """How many 40,000-address files of each kind the sitemap lists (MANUSCRIPT_SITEMAP_CHUNKS,
    default 0): the rollout's step. Read per request."""
    raw = (os.environ.get(SITEMAP_CHUNKS_ENV) or '').strip()
    return int(raw) if raw.isascii() and raw.isdigit() else 0


def sitemap_kinds() -> tuple:
    """The plain pages the sitemap may list: those robots.txt opens for indexing; none while
    indexing is withdrawn."""
    return {'texts': ('texts',), 'all': ('texts', 'records')}.get(robots_stage(), ())


def sitemap_file(kind: str, chunk: int) -> str:
    return f'{SITE_URL}/sitemap-manuscript-{kind}-{int(chunk)}.xml'


def page_url(kind: str, sys_id: str) -> str:
    return f'{SITE_URL}/manuscript/{sys_id}' + ('/text' if kind == 'texts' else '')


def sitemap_files(counts: dict) -> list:
    """The sitemap index's entries for the plain pages: for each kind listed, its released
    files, no more than its manuscripts fill. *counts*: {kind: number of manuscripts}."""
    released = sitemap_chunks_released()
    files = []
    for kind in sitemap_kinds():
        needed = (counts.get(kind, 0) + SITEMAP_CHUNK - 1) // SITEMAP_CHUNK
        files.extend(sitemap_file(kind, chunk) for chunk in range(min(released, needed)))
    return files


_sitemap_ids: dict = {}
_sitemap_built: dict = {}
_sitemap_lock = threading.Lock()


def sitemap_sys_ids(kind: str) -> list:
    """The manuscripts a kind's sitemap lists, sorted: every corpus record of the catalogue
    ('records'), or those with transcribed pages in the search index ('texts'). Kept once the
    catalogue is read to the end; [] until then, or while the index's page list is missing."""
    if kind in _sitemap_ids:
        return _sitemap_ids[kind]
    from shared.sys_id_patterns import CORPUS_SYS_ID_RE
    from web.state import state
    meta_mgr = state.meta_mgr
    loaded = getattr(meta_mgr, 'catalogue_loaded', None)
    if meta_mgr is None or loaded is None or not loaded():
        return []
    ids = [sys_id for sys_id in (getattr(meta_mgr, 'csv_bank', None) or {})
           if CORPUS_SYS_ID_RE.fullmatch(sys_id or '')]
    if kind == 'texts':
        load = getattr(state.searcher, '_load_browse_map', None) if state.searcher is not None else None
        try:
            browse_map = load() if load is not None else None
        except Exception:
            browse_map = None
        if not browse_map:
            return []
        ids = [sys_id for sys_id in ids if browse_map.get(sys_id)]
    with _sitemap_lock:
        _sitemap_ids.setdefault(kind, sorted(ids))
    return _sitemap_ids[kind]


def sitemap_index_entries() -> list:
    """The sitemap index's entries for the plain pages (web/api.py::sitemap_index); none while
    no page could be indexed."""
    kinds = sitemap_kinds()
    return sitemap_files({kind: len(sitemap_sys_ids(kind)) for kind in kinds}) if kinds else []


def records_cover(browse_ids: list) -> int:
    """How many of *browse_ids* (the Browse sitemap's manuscripts, sorted), from the first, the
    released records files list (web/sitemap_cache.py::chunks_listed takes out the
    Browse files those cover). 0 unless the sitemap lists the records, a record may be indexed
    (every source a record always shows has an entry and is not excluded) and the records list
    holds exactly the manuscripts *browse_ids* holds, in the same order."""
    if 'records' not in sitemap_kinds() or not all(allowed(key) for key in RECORD_ALWAYS_SHOWN):
        return 0
    records = sitemap_sys_ids('records')
    if not browse_ids or records != browse_ids:
        return 0
    return min(sitemap_chunks_released() * SITEMAP_CHUNK, len(records))


def sitemap_chunk(kind: str, chunk: int, sys_ids: list) -> Optional[str]:
    """One file of a kind's sitemap over *sys_ids* (sorted), or None when it is not listed."""
    if kind not in sitemap_kinds() or not 0 <= chunk < sitemap_chunks_released():
        return None
    ids = sys_ids[chunk * SITEMAP_CHUNK:(chunk + 1) * SITEMAP_CHUNK]
    if not ids:
        return None
    urls = '\n'.join(f'  <url>\n    <loc>{page_url(kind, sys_id)}</loc>\n'
                     '    <changefreq>monthly</changefreq>\n  </url>' for sys_id in ids)
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + urls + '\n</urlset>\n')


def register_sitemap_routes(app) -> None:
    """``/sitemap-manuscript-texts-<n>.xml`` and ``/sitemap-manuscript-records-<n>.xml``: 404
    unless that file is released (``sitemap_chunk``); else built once and kept gzip-compressed,
    and sent as the /browse sitemap's chunks are (web/sitemap_cache.py::chunk_response)."""
    # Request is imported at module level: the route's annotations are read from there.
    from fastapi.responses import Response

    from web.sitemap_cache import chunk_response

    def route(kind):
        def sitemap_manuscript_pages(chunk: int, request: Request):
            kept = _sitemap_built.get((kind, chunk))
            if kept is None or kind not in sitemap_kinds() or chunk >= sitemap_chunks_released():
                xml = sitemap_chunk(kind, chunk, sitemap_sys_ids(kind))
                if xml is None:
                    return Response(content='Not Found', status_code=404, media_type='text/plain',
                                    headers={'Cache-Control': 'no-store'})
                kept = gzip.compress(xml.encode('utf-8'), compresslevel=6, mtime=0)
                with _sitemap_lock:
                    kept = _sitemap_built.setdefault((kind, chunk), kept)
            return chunk_response(kept, request.headers.get('accept-encoding'), True)
        return sitemap_manuscript_pages

    for kind in ('texts', 'records'):
        app.add_api_route(f'/sitemap-manuscript-{kind}-{{chunk}}.xml', route(kind), methods=['GET'],
                          include_in_schema=False)
