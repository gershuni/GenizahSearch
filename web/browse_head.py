"""The head tags of a manuscript's /browse page: what its address may put in them.

``/browse`` builds its meta tags and two JSON-LD blocks from the ``sys_id`` and
``shelfmark`` of the request's address. Both are the visitor's own text, so they
reach the head only through this module:

- ``tag_sys_id`` accepts a ``sys_id`` only when the whole value is a system number.
  Anything else gets the page's generic tags, as an address with no ``sys_id`` does.
- ``json_ld_script`` writes a JSON-LD block that no value can close: the data goes
  through ``json.dumps``, and then ``<``, ``>`` and ``&`` become their JSON escapes.

``page_meta`` in ``web/main.py`` escapes the address it writes into attributes.

Until 2026-11-27 the page wrote these values as they came. The line meant to escape
``<`` in the Manuscript block replaced it with itself, so ``</script>`` in the
address closed the block (tests/render_smoke/test_browse_head_escaping.py).

The page also points to the manuscript's plain record (``web/record_page.py``), for a
fetcher that runs no scripts and so gets nothing of Browse's own page (AI traffic plan,
PR 3a, second part): ``plain_page_path``, ``alternate_link``, ``noscript_block``, and the
Manuscript data's ``subjectOf``. Its facts come only from a catalogue row that is really
there (``row_record``): while the catalogue loads, a missing row is not a missing
manuscript, so the block then holds the link alone. Every value is escaped here.
"""
from __future__ import annotations

import html
import json
from typing import Optional
from urllib.parse import quote

from shared.manuscript_record import ManuscriptRecord, record_from_row
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.language_address import language_url

# The plain record page's address (web/record_page.py::RECORD_PATH; a test keeps the two
# equal). Not imported: that module brings the web state and FastAPI with it.
RECORD_PATH = '/manuscript'
_RECORD_WORDS = "This manuscript's record as a plain page"
_LOOKUP_WORDS = 'Look this shelfmark up on a plain page'

# The escapes are built from character codes and never typed out. A JSON escape
# typed into a source file can be decoded on its way to disk, and "replace '<'
# with '<'" is what the guard this module replaces had become.
_BACKSLASH = chr(92)
_JSON_ESCAPES = {ord(ch): f'{_BACKSLASH}u{ord(ch):04x}' for ch in '<>&'}


def tag_sys_id(value: object) -> Optional[str]:
    """``value`` when all of it is a corpus system number, else None.

    The website holds no "My Library" records, so only the corpus namespace counts
    (shared/sys_id_patterns.py). ``fullmatch``: the pattern alone finds a system
    number anywhere in a longer text.
    """
    if not isinstance(value, str):
        return None
    return value if CORPUS_SYS_ID_RE.fullmatch(value) else None


def json_ld_script(data: dict) -> str:
    """``data`` as one ``<script type="application/ld+json">`` block.

    Whatever the values hold, the block's text has no ``<``, ``>`` or ``&``, and it
    parses back to ``data``.
    """
    body = json.dumps(data, ensure_ascii=False, indent=2).translate(_JSON_ESCAPES)
    return '<script type="application/ld+json">\n' + body + '\n</script>'


_CRUMBS = {'en': ('Home', 'Browse'), 'he': ('דף הבית', 'עיון')}


def breadcrumb_data(shelfmark: str, sys_id: str, site_url: str, lang: str = 'en') -> dict:
    """Home > Browse > this manuscript, as schema.org BreadcrumbList data, in ``lang``: its names
    and its addresses (``web/language_address.py``)."""
    lang = lang if lang in _CRUMBS else 'en'
    home, browse = _CRUMBS[lang]
    return {
        "@context": "https://schema.org",
        "@type": "BreadcrumbList",
        "itemListElement": [
            {"@type": "ListItem", "position": 1, "name": home, "item": site_url + language_url('/', lang)},
            {"@type": "ListItem", "position": 2, "name": browse, "item": site_url + language_url('/browse', lang)},
            {"@type": "ListItem", "position": 3, "name": shelfmark,
             "item": site_url + language_url(f"/browse?sys_id={sys_id}", lang)},
        ],
    }


def manuscript_data(shelfmark: str, sys_id: str, site_url: str, library_name: str = '',
                    record: Optional[ManuscriptRecord] = None, plain_page: Optional[str] = None,
                    lang: str = 'en') -> dict:
    """The manuscript as schema.org Manuscript data; the library only when it is known.

    ``subjectOf`` is its plain record page at ``plain_page``, when there is one (see
    ``record_may_exist``). With the catalogue's ``record``
    (``row_record``), the title is the ``headline`` and the other call numbers (the
    catalogue's own shelfmark among them when the address named it otherwise) are the
    ``alternateName``; without one, neither is said.
    """
    data = {
        "@context": "https://schema.org",
        "@type": "Manuscript",
        "name": shelfmark,
        "identifier": sys_id,
        # The address of the version in ``lang`` (web/language_address.py)
        "url": site_url + language_url(f"/browse?sys_id={sys_id}", lang),
        "isPartOf": {
            "@type": "Collection",
            "name": "Cairo Genizah",
        },
        "about": "Cairo Genizah manuscript fragment",
        "inLanguage": ["he", "arc", "jrb"],
    }
    if library_name:
        data["holdingArchive"] = {
            "@type": "ArchiveOrganization",
            "name": library_name,
        }
    if record is not None:
        if record.title:
            data["headline"] = record.title
        others = [c for c in dict.fromkeys([record.shelfmark, *record.other_call_numbers]) if c and c != shelfmark]
        if others:
            data["alternateName"] = others
    if plain_page:
        data["subjectOf"] = {
            "@type": "WebPage",
            "name": _RECORD_WORDS,
            "url": site_url + plain_page,
        }
    return data


# ---------------------------------------------------------------- the plain record page

def record_path(sys_id: str) -> str:
    """The plain record page of a checked system number."""
    return f'{RECORD_PATH}/{quote(sys_id, safe="")}'


def plain_page_path(sys_id: object, shelfmark: object) -> Optional[str]:
    """The plain page for a ``/browse`` address, or None when the address names no manuscript.

    A system number has its record. A shelfmark alone is not resolved here, on the server's
    event loop (the resolver passes over every catalogue entry): the record page looks it up
    (``/manuscript?shelfmark=``). A shelfmark that is a whole system number is one, as
    Browse itself opens it.
    """
    checked = tag_sys_id(sys_id)
    if checked:
        return record_path(checked)
    text = shelfmark.strip() if isinstance(shelfmark, str) else ''
    if not text:
        return None
    if tag_sys_id(text):
        return record_path(text)
    return f'{RECORD_PATH}?shelfmark={quote(text, safe="")}'


def record_may_exist(meta_mgr: object, sys_id: str) -> bool:
    """False only when the catalogue has been read to the end without ``sys_id``.

    The record page then answers "No such manuscript" (Browse can show a manuscript known
    only from the NLI cache), so nothing links to it. While the catalogue loads, a missing
    row proves nothing; nor does a catalogue that cannot be asked.
    """
    loaded = getattr(meta_mgr, 'catalogue_loaded', None)
    try:
        return not (callable(loaded) and loaded()) or sys_id in meta_mgr.csv_bank
    except Exception:
        return True


def head_shelfmark(sys_id: str, row, address_shelfmark) -> str:
    """The shelfmark the head names a manuscript by: a record whose shelfmark has no number by its own number,
    whatever the address says, as Browse's heading names it (shared/heading_shelfmark.py), and one whose shelfmark
    changed by the present one (an address may have the former, shared/shown_shelfmark.py); else the address's
    shelfmark (unless it is the system number itself), else the catalogue's, else the system number."""
    row = row or {}
    if row.get('heading_shelfmark'):
        return row['heading_shelfmark']
    address = '' if row.get('former_shelfmark') or (address_shelfmark or '').strip() == sys_id else address_shelfmark
    return address or row.get('shelfmark') or sys_id


def row_record(sys_id: str, row: object) -> Optional[ManuscriptRecord]:
    """The core facts of the manuscript's ``libraries.csv`` row, as the record page reads
    them; None when there is no row (the catalogue may still be loading)."""
    return record_from_row(sys_id, row, {}) if isinstance(row, dict) else None


def alternate_link(path: str, site_url: str) -> str:
    """``<link rel="alternate">`` to the plain page at ``path``."""
    return f'<link rel="alternate" type="text/html" href="{html.escape(site_url + path, quote=True)}">'


def noscript_block(path: str, record: Optional[ManuscriptRecord] = None, library_name: str = '') -> str:
    """A ``<noscript>`` block for a fetcher that runs no scripts: the link to the plain page,
    and with the catalogue's ``record`` its shelfmark, title and library (each only when
    there is one).

    In the page's body: a browser that runs scripts shows none of it. Every value is
    escaped, so no value can close the block.
    """
    facts = []
    if record is not None:
        facts = [(label, value) for label, value in (
            ('Shelfmark', record.shelfmark), ('Title', record.title), ('Library', library_name)) if value]
    words = _RECORD_WORDS if path.startswith(RECORD_PATH + '/') else _LOOKUP_WORDS
    href = html.escape(path, quote=True)
    parts = ['<noscript><div id="plain-record" lang="en">']
    if facts:
        parts.append('<dl>' + ''.join(f'<dt>{html.escape(label)}</dt><dd>{html.escape(value)}</dd>'
                                      for label, value in facts) + '</dl>')
    parts.append(f'<p>{html.escape(words)}: <a href="{href}">{href}</a></p></div></noscript>')
    return ''.join(parts)
