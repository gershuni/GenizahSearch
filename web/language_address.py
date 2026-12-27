# -*- coding: utf-8 -*-
"""A page's language in its address: ``?lang=he`` is the Hebrew page, the bare address the English.

A search engine sends no language preference, so before this it only ever saw the English pages.
Now each public page has a Hebrew address of its own that a crawler can reach and index:

- **The address.** ``?lang=he`` or ``?lang=en`` renders the page in that language whatever the
  browser or the visitor's stored choice says (``address_language``). Without it, or with any
  other value, the page follows the visitor as before (``web/translations.py::visitor_language``).
  The bare address is the English version and the ``x-default``: a crawler that names no
  language already gets English there, and the links to it keep their standing. ``?lang=en`` is
  the English page asked for explicitly; its canonical is the bare address.
- **What it tells a search engine** (``alternates_head``, only on ``LANGUAGE_PAGES``): a
  self-canonical, the ``hreflang`` alternates ``he``, ``en`` and ``x-default``, and
  ``og:locale:alternate``. The sitemaps list both versions with the same alternates
  (``sitemap_url``).
- **The cache.** With ``lang`` in the address, what the page says before any script runs depends
  on the address alone, never on a cookie or ``Accept-Language``; without it, it depends on both,
  and the page says so (``VARY_WITHOUT_LANGUAGE``, ``web/framework_patches.py``).
- **The stored choice** (``remember_address_language``): an address language fills a visitor's
  missing choice, so the next page they open is in the same language, and never overwrites one.
- **Links from a Hebrew page** (``localized_href``): the menu and the plain block's links to
  ``LANGUAGE_PAGES`` keep ``?lang=he``, so a crawler that came in Hebrew walks on in Hebrew.

No NiceGUI page code: ``web/main.py``, ``web/site_head.py``, ``web/browse_head.py``,
``web/sitemap_cache.py`` and ``web/api.py`` call these.
"""
from __future__ import annotations

import html
from typing import Optional
from urllib.parse import urlsplit

from nicegui.storage import request_contextvar

SITE_URL = 'https://genizahsearch.com'
LANGUAGES = ('he', 'en')
PARAM = 'lang'
# The pages with a language address. Every other page keeps one address in the visitor's language.
LANGUAGE_PAGES = ('/', '/start', '/about', '/help', '/browse')
# And the pages under these: a topic of Help each (web/pages/help.py).
LANGUAGE_FOLDERS = ('/help/',)
OG_LOCALES = {'he': 'he_IL', 'en': 'en_US'}
# The header of a page reached without a language in its address: what it says depends on the
# browser's language (and on the session cookie, whose ``Vary: Cookie`` Starlette's session
# middleware adds itself).
VARY_WITHOUT_LANGUAGE = 'Accept-Language'
XHTML_NS = 'http://www.w3.org/1999/xhtml'


def language_param(query_params) -> Optional[str]:
    """``'he'`` or ``'en'`` when the address names it (the last ``lang`` given wins), else None."""
    if query_params is None:
        return None
    try:
        values = query_params.getlist(PARAM) if hasattr(query_params, 'getlist') else [query_params.get(PARAM)]
    except Exception:
        return None
    value = values[-1] if values else None
    value = value.strip().lower() if isinstance(value, str) else None
    return value if value in LANGUAGES else None


def address_language(request=None) -> Optional[str]:
    """The language the current request's address names, or None (no request, no ``lang``)."""
    if request is None:
        request = request_contextvar.get()
    if request is None:
        return None
    return language_param(getattr(request, 'query_params', None))


def remember_address_language(lang: Optional[str], get, put) -> None:
    """Store ``lang`` as the visitor's choice when they have none; never overwrite one.

    ``get`` and ``put`` read and write the visitor's ``ui_language`` (``web/safe_storage.py``).
    """
    if lang not in LANGUAGES:
        return
    try:
        if get('ui_language') in LANGUAGES:
            return
        put('ui_language', lang)
    except Exception:
        pass  # storage unavailable: the address still decides this page


def _page_path(path_and_query: str) -> str:
    return urlsplit(path_and_query).path or '/'


def has_language_address(path_and_query: str) -> bool:
    """Whether the page at ``path_and_query`` has a Hebrew address of its own."""
    path = _page_path(path_and_query)
    return path in LANGUAGE_PAGES or path.startswith(LANGUAGE_FOLDERS)


def language_url(path_and_query: str, lang: str) -> str:
    """``path_and_query`` in ``lang``: ``lang=he`` as its last parameter, or without ``lang`` for
    English. Its other parameters keep their order and their text exactly as given (a canonical
    address repeats what it was handed); an earlier ``lang`` is replaced."""
    path, _, fragment = path_and_query.partition('#')
    path, _, query = path.partition('?')
    params = [part for part in query.split('&') if part and part.split('=', 1)[0] != PARAM]
    if lang == 'he':
        params.append(f'{PARAM}=he')
    return (path or '/') + ('?' + '&'.join(params) if params else '') + ('#' + fragment if fragment else '')


def localized_href(href: str, lang: Optional[str] = None) -> str:
    """``href`` with ``?lang=he`` when the current page was reached in Hebrew by its address and
    ``href`` is one of ``LANGUAGE_PAGES``; else ``href`` as it is."""
    page_lang = address_language() if lang is None else lang
    if page_lang != 'he' or not isinstance(href, str) or not href.startswith('/') or href.startswith('//'):
        return href
    return language_url(href, 'he') if has_language_address(href) else href


def alternates_head(path_and_query: str) -> str:
    """The ``hreflang`` alternates of a page with a language address: ``he``, ``en`` and
    ``x-default`` (the English, bare address); the same lines on both versions."""
    he = html.escape(SITE_URL + language_url(path_and_query, 'he'))
    en = html.escape(SITE_URL + language_url(path_and_query, 'en'))
    return (f'<link rel="alternate" hreflang="he" href="{he}">\n'
            f'<link rel="alternate" hreflang="en" href="{en}">\n'
            f'<link rel="alternate" hreflang="x-default" href="{en}">\n')


def og_locale_alternate(lang: str) -> str:
    """The ``og:locale:alternate`` tag: the other language's locale."""
    other = 'en' if lang == 'he' else 'he'
    return f'<meta property="og:locale:alternate" content="{OG_LOCALES[other]}">\n'


def sitemap_url(path_and_query: str, extra: str = '') -> str:
    """Both versions of a page as two sitemap ``<url>`` entries, each with the three alternates.
    ``extra`` (``<changefreq>`` and the like) goes into both. The sitemap needs ``xmlns:xhtml``."""
    he = html.escape(SITE_URL + language_url(path_and_query, 'he'))
    en = html.escape(SITE_URL + language_url(path_and_query, 'en'))
    links = (f'    <xhtml:link rel="alternate" hreflang="he" href="{he}"/>\n'
             f'    <xhtml:link rel="alternate" hreflang="en" href="{en}"/>\n'
             f'    <xhtml:link rel="alternate" hreflang="x-default" href="{en}"/>\n')
    return '\n'.join(f'  <url>\n    <loc>{loc}</loc>\n{links}{extra}  </url>' for loc in (en, he))


def urlset_open() -> str:
    """The opening of a sitemap whose entries carry ``xhtml:link`` alternates."""
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
            f'xmlns:xhtml="{XHTML_NS}">\n')


# The header's language switch, by the language it leads to: its label and its tooltip, each in
# that language whatever the page's own, so the reader who needs the switch can read it (web/main.py
# marks both translate="no", so a browser's translation of the page leaves them alone).
LANGUAGE_SWITCH = {
    'he': ('עברית', 'מעבר לעברית'),
    'en': ('English', 'Switch to English'),
}
# The switch's class: the header draws it (web/main.py), the translation script presses it.
LANGUAGE_SWITCH_CLASS = 'lang-btn-header'
# How long the translation script waits for the switch's answer before it opens the Hebrew address itself.
TRANSLATED_FALLBACK_MS = 5000


def switch_language_js(lang: str) -> str:
    """The language switch's script: open the page in the address bar at ``lang``'s address,
    every other parameter and the fragment kept. Both directions name the language, so the switch
    works even when the stored choice could not be written. A tour of What's New goes on at its stop:
    its script (``web/static/js/whats_new_tour.js``) took it out of the address, and puts it back here."""
    lang = lang if lang in LANGUAGES else 'en'
    return (f"(() => {{ const u = new URL(window.location.href); u.searchParams.set('{PARAM}', '{lang}');"
            " if (window.gsTourKeep) window.gsTourKeep(u);"
            " window.location.assign(u.toString()); })()")


def translated_hebrew_redirect_js() -> str:
    """On an English page, watch for Chrome translating it into Hebrew, then choose Hebrew as the
    header's switch does, by pressing it: the switch saves the visitor's choice and opens the
    page's Hebrew address, so the next page opens in Hebrew too. Opening the address alone left
    a saved English choice in place, and every later page opened in English, was translated and
    reloaded. NiceGUI holds the press until the page is connected; with no switch, or no answer
    within ``TRANSLATED_FALLBACK_MS``, the script opens the Hebrew address itself (that page in
    Hebrew, the choice unsaved)."""
    return f"""
    (() => {{
        const root = document.documentElement;
        let chosen = false;
        function chooseHebrew() {{
            setTimeout(() => {{ {switch_language_js('he')}; }}, {TRANSLATED_FALLBACK_MS});
            const press = (tries) => {{
                const button = document.querySelector('.{LANGUAGE_SWITCH_CLASS}');
                if (button) {{ button.click(); return; }}
                if (tries > 0) setTimeout(() => press(tries - 1), 50);
            }};
            press({TRANSLATED_FALLBACK_MS // 50});
        }}
        function checkTranslation() {{
            // Arabic and Persian translations also get translated-rtl.
            if (!chosen && root.classList.contains('translated-rtl') && /^(he|iw)(-|$)/i.test(root.lang)) {{
                chosen = true;
                observer.disconnect();
                chooseHebrew();
            }}
        }}
        const observer = new MutationObserver(checkTranslation);
        observer.observe(root, {{attributes: true, attributeFilter: ['class', 'lang']}});
        checkTranslation();
    }})();
    """


def vary_page_language(request, response) -> None:
    """Add ``VARY_WITHOUT_LANGUAGE`` to a page's HTML reached without a language in its address:
    its language then follows the visitor's cookie and browser, so a cache must not keep one
    visitor's page for another. With ``lang`` in the address the address alone decides."""
    try:
        if language_param(request.query_params) is not None:
            return
        if not (response.headers.get('content-type') or '').startswith('text/html'):
            return
        present = [v.strip() for v in (response.headers.get('vary') or '').split(',') if v.strip()]
        lowered = {v.lower() for v in present}
        added = [v.strip() for v in VARY_WITHOUT_LANGUAGE.split(',') if v.strip().lower() not in lowered]
        if added:
            response.headers['Vary'] = ', '.join(present + added)
    except Exception:
        pass  # a header the response cannot take: the page is still served


def static_sitemap_xml(pages) -> str:
    """``/sitemap-static.xml`` from ``(path, priority, changefreq)``: a page with a language
    address as both versions with their alternates, every other page once, as before."""
    entries = []
    for path, priority, freq in pages:
        extra = f'    <changefreq>{freq}</changefreq>\n    <priority>{priority}</priority>\n'
        if has_language_address(path):
            entries.append(sitemap_url(path, extra))
        else:
            entries.append(f'  <url>\n    <loc>{html.escape(SITE_URL + path)}</loc>\n{extra}  </url>')
    return urlset_open() + '\n'.join(entries) + '\n</urlset>\n'


def keep_language_in_history_js(lang: Optional[str]) -> str:
    """For a page reached with ``lang`` in its address: a script that keeps ``lang`` on every
    same-site address the page itself writes with ``history.replaceState`` / ``pushState``
    (Browse after each manuscript load, a search, a catalogue filter), so a reload or a copied
    address stays in that language. An address that names a language already, or another site's,
    is left as it is; the rest of the address is kept as written. '' without an address language."""
    if lang not in LANGUAGES:
        return ''
    return (
        "(() => { const L = '" + lang + "';"
        " const keep = (url) => { try {"
        " if (url === undefined || url === null) return url;"
        " const text = String(url); const u = new URL(text, location.href);"
        " if (u.origin !== location.origin || u.searchParams.has('" + PARAM + "')) return url;"
        " const at = text.indexOf('#'); const head = at < 0 ? text : text.slice(0, at);"
        " const tail = at < 0 ? '' : text.slice(at);"
        " return head + (head.indexOf('?') < 0 ? '?' : '&') + '" + PARAM + "=' + L + tail;"
        " } catch (e) { return url; } };"
        " for (const name of ['replaceState', 'pushState']) {"
        " const original = history[name];"
        " history[name] = function (state, title, url) { return original.call(this, state, title, keep(url)); };"
        " } })();"
    )
