# -*- coding: utf-8 -*-
"""What a page's first response says before any script runs: its language, its words for a
manuscript, a plain block for a reader that runs no scripts, and the home page's structured data.

Most of a page arrives over the websocket after the first response, so a fetcher that runs no
scripts reads only what is here.

- **The language.** A page is written in one language for each request, the visitor's
  (``web/translations.py::visitor_language``: their saved choice, else their browser's; English
  when the browser names none, as with most crawlers). ``set_document_language`` records it on
  the request, and the ``<html>`` tag that ``web/framework_patches.py`` patches into NiceGUI's
  template writes it as ``lang`` and ``dir``; ``og_locale`` gives the matching Open Graph
  locale. Before this, every page said ``lang="he"`` and ``og:locale`` ``he_IL`` whatever it
  was written in. The public pages also have a language address (``?lang=he`` Hebrew, the bare
  address English; ``web/language_address.py``): the address then decides the language, and the
  head names both versions.
- **A manuscript's title and description** (``record_title``, ``record_description``): its
  shelfmark, title and library from the catalogue, in the page's language. Never any of its
  text: the sources' terms for passing transcriptions on have not been checked (see
  ``web/crawler_visibility.py::RECORD_PAGE_PATH``). The title is left out when it only repeats
  the shelfmark or another of the manuscript's call numbers.
- **The plain block** (``info_block``), for a client that runs no scripts (link previews, most AI
  fetchers): a ``<noscript>`` block, as ``/browse`` has one (``web/browse_head.py::noscript_block``),
  with the page's visible ``<h1>`` and the sentence under it, word for word, and plain links to
  the main public pages. A browser that runs scripts shows none of it, and a crawler that renders
  the page gets nothing from it: that crawler reads the page's own ``<h1>`` and its menu and footer
  links, the same words (``tests/test_info_pages_in_a_browser.py``).
- **Structured data** for the home page (``website_data``, ``organization_data``,
  ``dataset_data``), written with ``web/browse_head.py::json_ld_script``. The dataset's facts
  are the ones the home page states under "Data Sources" (``web/pages/home.py``): the MiDRASH
  transcriptions, their Zenodo DOI and their CC BY 4.0 licence.

No NiceGUI page code: ``web/main.py`` wires these into its routes.
"""
from __future__ import annotations

import html
import unicodedata
from typing import Iterable

from nicegui.storage import request_contextvar

from shared.genizah_translations import TRANSLATIONS
from web.language_address import language_url, localized_href

SITE_URL = 'https://genizahsearch.com'
SITE_NAME = {'en': 'Dicta Genizah Search', 'he': 'אתר הגניזה של דיקטה'}
LANGUAGES = ('he', 'en')
OG_LOCALES = {'he': 'he_IL', 'en': 'en_US'}
DIRECTIONS = {'he': 'rtl', 'en': 'ltr'}
# The attributes of request.state that the patched <html> tag reads
# (web/framework_patches.py::_PATCHED_HTML_TAG); a test keeps the two equal.
HTML_LANG_ATTR = 'genizah_html_lang'
HTML_DIR_ATTR = 'genizah_html_dir'
# The site's square icon, for the Organization's logo (the social card, og-image.png, is 1200x630).
LOGO_URL = f'{SITE_URL}/static/genizahsearch-icon-512.png'


def page_language(lang: object) -> str:
    """``lang`` when it is one of the site's languages, else Hebrew (the template's own default)."""
    return lang if lang in LANGUAGES else 'he'


def tr_in(lang: str, text: str) -> str:
    """``text`` (an English UI string) in ``lang``: its Hebrew entry, or itself."""
    return TRANSLATIONS.get(text, text) if page_language(lang) == 'he' else text


def og_locale(lang: str) -> str:
    return OG_LOCALES[page_language(lang)]


def set_document_language(lang: str) -> None:
    """Have this request's ``<html>`` tag say ``lang`` and its direction.

    Outside a request (a test calling ``page_meta`` alone) there is nothing to set.
    """
    request = request_contextvar.get()
    state = getattr(request, 'state', None)
    if state is None:
        return
    lang = page_language(lang)
    try:
        setattr(state, HTML_LANG_ATTR, lang)
        setattr(state, HTML_DIR_ATTR, DIRECTIONS[lang])
    except Exception:
        pass  # a request without a writable state keeps the template's default


def titled(lang: str, name: str) -> str:
    """``name | <the site's name in lang>``: a page's <title>."""
    return f'{name} | {SITE_NAME[page_language(lang)]}'


# ---------------------------------------------------------------- one manuscript

def _name_key(value: str) -> str:
    """Letters and digits only, case-folded: "Or.1080 127" and "OR 1080/127" are one name."""
    return ''.join(ch for ch in unicodedata.normalize('NFKC', value or '').casefold() if ch.isalnum())


def distinct_title(title: str, shelfmark: str, call_numbers: Iterable[str] = ()) -> str:
    """``title``, or '' when it only repeats the shelfmark or another of the manuscript's call numbers."""
    title = (title or '').strip()
    key = _name_key(title)
    if not key:
        return ''
    if any(key == _name_key(name) for name in (shelfmark, *call_numbers) if name):
        return ''
    return title


def record_library(lang: str, library_code: str) -> str:
    """A manuscript's holding library in ``lang``: its full name, else its code; '' without one."""
    code = (library_code or '').strip()
    if not code:
        return ''
    from shared.browse_map_utils import get_library_display
    return get_library_display(code, short=False, lang=page_language(lang)) or code


def record_title(lang: str, shelfmark: str, library: str = '') -> str:
    """The <title> of a manuscript's Browse page: its shelfmark and holding library.

    The served head writes it (``web/main.py``'s ``/browse``), and Browse writes the same again
    once a manuscript is shown (``web/pages/browse.py::_update_browser_url``), with the library
    from ``record_library`` in the page's language both times.
    """
    name = f'{shelfmark} — {library}' if library and _name_key(library) != _name_key(shelfmark) else shelfmark
    return titled(lang, name)


def record_description(lang: str, shelfmark: str, title: str = '', library: str = '') -> str:
    """The meta description of a manuscript's Browse page, from its catalogue facts alone."""
    if page_language(lang) == 'he':
        text = f'צפייה בכתב היד {shelfmark} מגניזת קהיר'
        text += f': {title}' if title else ''
        text += f', {library}' if library else ''
        return text + ' — תמונות, תעתיק, קטלוג וביבליוגרפיה.'
    text = f'View Cairo Genizah manuscript {shelfmark}'
    text += f': {title}' if title else ''
    text += f', held by {library}' if library else ''
    return text + ' — images, transcription, catalog, bibliography, and scholarly metadata.'


# ---------------------------------------------------------------- the plain block

# The main public pages, with the labels the side menu gives them. None is behind a switch.
MAIN_PAGES = (
    ('/', 'Home'),
    ('/start', 'Start Here'),
    ('/search', 'Search'),
    ('/browse', 'Browse by Shelfmark'),
    ('/catalog-browse', 'Browse by Identification'),
    ('/discoveries', 'Community'),
    ('/about', 'About the Genizah'),
    ('/help', 'Help Center'),
    ('/privacy', 'Privacy Policy'),
)

# Each information page's heading and sentence exactly as its visible page shows them (the <h1> and
# the text under it), so the plain block says nothing a visitor does not see; and its meta
# description. English UI strings with their Hebrew in shared/genizah_translations.py, except
# /start, whose page keeps its own copy table (web/pages/start.py::_copy).
INFO_PAGES = {
    '/': ('Dicta Genizah Search: Full-Text Manuscript Search',
          'Search MiDRASH transcriptions across 255,000+ manuscripts: text, variants, parallels, joins, and images',
          None),
    '/start': (None, None,
               'A guided introduction to the Cairo Genizah, prepared searches, selected manuscripts, and research tools.'),
    '/about': ('The Cairo Genizah',
               'When they opened the attic of the Ben Ezra Synagogue in Cairo, they found the largest archive of '
               'medieval Jewish life ever discovered — over 350,000 pages spanning a thousand years.',
               None),
    # The Help page shows no sentence under its heading: its block has the heading and the links alone.
    '/help': ('Help Center', None,
              'User guide for Dicta Genizah Search: full-text search, Advanced (Responsa-style) syntax, catalog browsing, '
              'manuscript viewer, fragment puzzle, and research tools.'),
}


def _start_copy(key: str, lang: str) -> str:
    from web.pages.start import _copy
    return _copy(key, page_language(lang))


def info_heading(path: str, lang: str) -> str:
    """The page's visible <h1>."""
    if path == '/start':
        return _start_copy('title', lang)
    return tr_in(lang, INFO_PAGES[path][0])


def info_sentence(path: str, lang: str) -> str:
    """The sentence the page shows under its heading; '' when it shows none."""
    if path == '/start':
        return _start_copy('lead', lang)
    sentence = INFO_PAGES[path][1]
    return tr_in(lang, sentence) if sentence else ''


def info_description(path: str, lang: str) -> str:
    """The page's meta description: its own, else the sentence it shows."""
    description = INFO_PAGES[path][2]
    return tr_in(lang, description) if description else info_sentence(path, lang)


def info_title(path: str, lang: str) -> str:
    """The page's <title>: the home page's heading alone, another page's heading and the site's name."""
    return info_heading(path, lang) if path == '/' else titled(lang, info_heading(path, lang))


def info_block(path: str, lang: str, heading: str = '', sentence: str = '') -> str:
    """The ``<noscript>`` block of an information page in ``lang``: its heading, its sentence, and
    a list of links to the main pages (the page itself left out). A page under ``path`` gives a
    ``heading`` and a ``sentence`` of its own, and links to ``path`` too."""
    lang = page_language(lang)
    # From a page reached in Hebrew by its address, the pages with a Hebrew address keep it.
    links = ''.join(f'<li><a href="{html.escape(localized_href(href), quote=True)}">'
                    f'{html.escape(tr_in(lang, label))}</a></li>'
                    for href, label in MAIN_PAGES if heading or href != path)
    sentence = sentence or info_sentence(path, lang)
    return (f'<noscript><div id="plain-page" lang="{lang}" dir="{DIRECTIONS[lang]}">'
            f'<h1>{html.escape(heading or info_heading(path, lang))}</h1>'
            f'{f"<p>{html.escape(sentence)}</p>" if sentence else ""}'
            f'<nav><ul>{links}</ul></nav></div></noscript>')


# ---------------------------------------------------------------- structured data

_DICTA = {'@type': 'Organization', 'name': 'Dicta — The Israel Center for Text Analysis', 'url': 'https://dicta.org.il'}
_WEBSITE_DESCRIPTION = {
    'he': 'חיפוש מלא בכתבי יד מהגניזה הקהירית — טקסטים, תמונות, קטלוג ומטא-דאטה מ-255,000 קטעי גניזת קהיר.',
    'en': 'Full-text search of Cairo Genizah manuscripts — texts, images, catalogue and metadata for 255,000 '
          'Cairo Genizah fragments.',
}
# As the home page's "Data Sources" box gives them (web/pages/home.py).
MIDRASH_DOI = 'https://doi.org/10.5281/zenodo.17734473'
MIDRASH_DATASET = 'MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments'
CC_BY_4 = 'https://creativecommons.org/licenses/by/4.0/'


def website_data(lang: str) -> dict:
    """The WebSite as the home page in ``lang`` gives it: its address and language are that version's."""
    lang = page_language(lang)
    return {
        '@context': 'https://schema.org',
        '@type': 'WebSite',
        'name': SITE_NAME['en'],
        'alternateName': 'חיפוש בגניזה הקהירית',
        'url': SITE_URL + language_url('/', lang),
        'description': _WEBSITE_DESCRIPTION[lang],
        'inLanguage': lang,
        'publisher': dict(_DICTA),
    }


def organization_data() -> dict:
    return {
        '@context': 'https://schema.org',
        '@type': 'Organization',
        'name': SITE_NAME['en'],
        'alternateName': 'חיפוש בגניזה הקהירית — דיקטה',
        'url': SITE_URL,
        'logo': LOGO_URL,
        'parentOrganization': dict(_DICTA),
    }


_DATASET_DESCRIPTION = {
    'en': ('Automatic transcriptions of Cairo Genizah fragments, produced by the MiDRASH Project '
           '(supported by the European Union): a machine-reading pipeline trained on medieval '
           'Hebrew manuscripts.'),
    'he': ('תעתיקים אוטומטיים של קטעי הגניזה הקהירית, שהפיק פרויקט MiDRASH (בתמיכת האיחוד האירופי): '
           'מנוע קריאת-מכונה שאומן על כתבי יד עבריים מימי הביניים.'),
}


def dataset_data(lang: str = 'en') -> dict:
    """The transcriptions the site searches, as the home page cites them; described in ``lang``.
    The dataset's own name stays as it is published."""
    return {
        '@context': 'https://schema.org',
        '@type': 'Dataset',
        'name': MIDRASH_DATASET,
        'description': _DATASET_DESCRIPTION[page_language(lang)],
        'url': MIDRASH_DOI,
        'identifier': MIDRASH_DOI,
        'license': CC_BY_4,
        'datePublished': '2025',
        'publisher': {'@type': 'Organization', 'name': 'Zenodo'},
    }
