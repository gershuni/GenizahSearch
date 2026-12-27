# -*- coding: utf-8 -*-
"""A page's language in its address (web/language_address.py): the address decides the page's
language, the head and the sitemaps name both versions, and the stored choice is filled, never
overwritten. Pure functions; the pages themselves are checked in
tests/render_smoke/test_site_head_render_smoke.py."""
from __future__ import annotations

import xml.etree.ElementTree as ET
from types import SimpleNamespace

import pytest
from starlette.datastructures import QueryParams

from web import language_address as la
from web import sitemap_cache
from web.browse_head import breadcrumb_data, manuscript_data
from web.site_head import dataset_data, website_data

SITE = 'https://genizahsearch.com'
NS = {'s': 'http://www.sitemaps.org/schemas/sitemap/0.9', 'x': 'http://www.w3.org/1999/xhtml'}


@pytest.mark.parametrize('query,expected', [
    ('lang=he', 'he'), ('lang=en', 'en'), ('lang=HE', 'he'), ('lang=fr', None), ('', None),
    ('lang=', None), ('sys_id=990000000000000001&lang=he', 'he'), ('lang=en&lang=he', 'he'),
])
def test_the_address_names_the_language(query, expected):
    assert la.language_param(QueryParams(query)) == expected
    assert la.address_language(SimpleNamespace(query_params=QueryParams(query))) == expected


def test_no_request_names_no_language():
    assert la.address_language() is None


@pytest.mark.parametrize('given,lang,expected', [
    ('/', 'he', '/?lang=he'),
    ('/', 'en', '/'),
    ('/browse?sys_id=990001&lang=en', 'he', '/browse?sys_id=990001&lang=he'),
    ('/browse?lang=he&sys_id=990001', 'en', '/browse?sys_id=990001'),
    ('/browse?sys_id=990001&lang=he', 'he', '/browse?sys_id=990001&lang=he'),
    ('/about#history', 'he', '/about?lang=he#history'),
])
def test_language_url_puts_lang_last_and_keeps_the_rest(given, lang, expected):
    assert la.language_url(given, lang) == expected
    assert la.language_url(la.language_url(given, lang), lang) == expected


def test_localized_href_only_from_a_hebrew_address_and_only_to_pages_with_one():
    assert la.localized_href('/about', 'he') == '/about?lang=he'
    assert la.localized_href('/browse?sys_id=990001', 'he') == '/browse?sys_id=990001&lang=he'
    assert la.localized_href('/search', 'he') == '/search'
    assert la.localized_href('/about', 'en') == '/about'
    assert la.localized_href('//elsewhere.example/about', 'he') == '//elsewhere.example/about'
    assert la.localized_href('/about') == '/about'   # no request: no address language


def test_the_alternates_are_the_same_on_both_versions_and_x_default_is_english():
    head = la.alternates_head('/browse?sys_id=990001&lang=he')
    assert head == la.alternates_head('/browse?sys_id=990001')
    assert f'hreflang="he" href="{SITE}/browse?sys_id=990001&amp;lang=he"' in head
    assert f'hreflang="en" href="{SITE}/browse?sys_id=990001"' in head
    assert f'hreflang="x-default" href="{SITE}/browse?sys_id=990001"' in head
    assert la.og_locale_alternate('he') == '<meta property="og:locale:alternate" content="en_US">\n'
    assert la.og_locale_alternate('en') == '<meta property="og:locale:alternate" content="he_IL">\n'


def test_only_the_public_pages_have_a_language_address():
    for path in ('/', '/start', '/about', '/help', '/browse', '/browse?sys_id=990001'):
        assert la.has_language_address(path)
    for path in ('/search', '/catalog-browse', '/discoveries', '/manuscript/990001', '/privacy'):
        assert not la.has_language_address(path)


class _Store(dict):
    def get(self, key, default=None):
        return super().get(key, default)

    def put(self, key, value):
        self[key] = value


def test_the_address_fills_a_missing_choice_and_never_overwrites_one():
    empty = _Store()
    la.remember_address_language('he', empty.get, empty.put)
    assert empty == {'ui_language': 'he'}
    chosen = _Store(ui_language='en')
    la.remember_address_language('he', chosen.get, chosen.put)
    assert chosen == {'ui_language': 'en'}
    untouched = _Store()
    la.remember_address_language(None, untouched.get, untouched.put)
    assert untouched == {}


def _response(content_type='text/html; charset=utf-8', vary=None):
    headers = {'content-type': content_type}
    if vary:
        headers['vary'] = vary
    return SimpleNamespace(headers=headers)


def test_a_page_without_lang_varies_on_the_visitor_and_one_with_it_does_not():
    bare = _response(vary='Accept-Encoding')
    la.vary_page_language(SimpleNamespace(query_params=QueryParams('')), bare)
    assert bare.headers['Vary'] == 'Accept-Encoding, Accept-Language'
    addressed = _response()
    la.vary_page_language(SimpleNamespace(query_params=QueryParams('lang=he')), addressed)
    assert 'Vary' not in addressed.headers
    data = _response(content_type='application/json')
    la.vary_page_language(SimpleNamespace(query_params=QueryParams('')), data)
    assert 'Vary' not in data.headers


def test_the_switch_script_keeps_the_address_and_names_the_language():
    script = la.switch_language_js('he')
    assert "searchParams.set('lang', 'he')" in script and 'location.href' in script
    assert "searchParams.set('lang', 'en')" in la.switch_language_js('anything')
    assert 'if (window.gsTourKeep) window.gsTourKeep(u)' in script       # a tour of What's New goes on
    # A script the browser can run: every bracket closed, none left over
    for opening, closing in ('()', '{}'):
        assert script.count(opening) == script.count(closing), script


def _urls(xml_text):
    root = ET.fromstring(xml_text)
    return [(u.find('s:loc', NS).text,
             {link.get('hreflang'): link.get('href') for link in u.findall('x:link', NS)})
            for u in root.findall('s:url', NS)]


def test_a_manuscript_chunk_lists_both_versions_with_reciprocal_alternates():
    ids = ['990000000000000001', '990000000000000002']
    urls = _urls(sitemap_cache.chunk_xml(ids))
    assert len(urls) == 4
    for loc, links in urls:
        assert set(links) == {'he', 'en', 'x-default'}
        assert loc in (links['he'], links['en'])
        assert links['x-default'] == links['en']
    assert urls[1][0] == f'{SITE}/browse?sys_id={ids[0]}&lang=he'
    assert sitemap_cache.CHUNK_SIZE * 2 <= 50000   # the protocol's limit of <url> a file


def test_the_static_sitemap_lists_both_versions_of_the_public_pages_only():
    xml_text = la.static_sitemap_xml([('/', '1.0', 'weekly'), ('/about', '0.6', 'monthly'),
                                      ('/privacy', '0.3', 'yearly')])
    locs = [loc for loc, _links in _urls(xml_text)]
    assert locs == [f'{SITE}/', f'{SITE}/?lang=he', f'{SITE}/about', f'{SITE}/about?lang=he',
                    f'{SITE}/privacy']
    assert dict(_urls(xml_text))[f'{SITE}/privacy'] == {}


def test_the_structured_data_is_in_the_page_language():
    assert website_data('he')['url'] == f'{SITE}/?lang=he' and website_data('he')['inLanguage'] == 'he'
    assert website_data('en')['url'] == f'{SITE}/' and website_data('en')['inLanguage'] == 'en'
    assert 'תעתיקים' in dataset_data('he')['description']
    assert dataset_data()['description'].startswith('Automatic transcriptions')
    crumbs = breadcrumb_data('T-S 1.1', '990001', SITE, 'he')['itemListElement']
    assert [c['name'] for c in crumbs[:2]] == ['דף הבית', 'עיון']
    assert crumbs[2]['item'] == f'{SITE}/browse?sys_id=990001&lang=he'
    assert breadcrumb_data('T-S 1.1', '990001', SITE)['itemListElement'][0]['name'] == 'Home'
    assert manuscript_data('T-S 1.1', '990001', SITE, lang='he')['url'] == f'{SITE}/browse?sys_id=990001&lang=he'
    assert manuscript_data('T-S 1.1', '990001', SITE)['url'] == f'{SITE}/browse?sys_id=990001'


def _history_after(lang, calls):
    """Run the history guard in node against a fake history and return the URLs it was handed."""
    import json
    import shutil
    import subprocess
    node = shutil.which('node')
    if node is None:
        pytest.skip('node is not installed')
    script = (
        "const seen = [];"
        "global.location = {href: 'https://genizahsearch.com/browse?sys_id=990001&lang=" + (lang or '') + "',"
        " origin: 'https://genizahsearch.com'};"
        "global.history = {replaceState(s, t, u) { seen.push(u); }, pushState(s, t, u) { seen.push(u); }};"
        + la.keep_language_in_history_js(lang) +
        f"for (const [name, url] of {json.dumps(calls)}) history[name](null, '', url);"
        "console.log(JSON.stringify(seen));"
    )
    return json.loads(subprocess.run([node, '-e', script], capture_output=True, text=True, check=True).stdout)


def test_the_history_guard_keeps_the_address_language_on_every_rewrite():
    seen = _history_after('he', [
        ['replaceState', '/browse?sys_id=990002&page=3'],      # Browse after a manuscript loads
        ['replaceState', '/search'],                           # Search cleared
        ['pushState', '/browse?sys_id=990003&page=1#top'],
        ['replaceState', '/browse?sys_id=990004&lang=en'],     # a language named already is kept
        ['replaceState', 'https://elsewhere.example/x'],       # another site: untouched
        ['replaceState', None],
    ])
    assert seen == ['/browse?sys_id=990002&page=3&lang=he', '/search?lang=he',
                    '/browse?sys_id=990003&page=1&lang=he#top', '/browse?sys_id=990004&lang=en',
                    'https://elsewhere.example/x', None]


def test_without_an_address_language_there_is_no_guard():
    assert la.keep_language_in_history_js(None) == ''
    assert la.keep_language_in_history_js('fr') == ''


def _translated(lang, *, with_switch=True):
    """Run the translation script in node against a fake page that Chrome then marks translated
    into ``lang`` (class ``translated-rtl``, ``lang`` on <html>): how often the header's switch
    was pressed, the addresses opened before the fallback timer, and those opened after it."""
    import json
    import shutil
    import subprocess
    node = shutil.which('node')
    if node is None:
        pytest.skip('node is not installed')
    script = (
        "const timers = []; global.setTimeout = (fn, ms) => { timers.push([fn, ms]); };"
        "let watch = null; global.MutationObserver = class {"
        " constructor(cb) { watch = cb; } observe() {} disconnect() { watch = null; } };"
        "const classes = new Set(); const root = {classList: {contains: (c) => classes.has(c)}, lang: 'en'};"
        "let presses = 0;"
        "global.document = {documentElement: root, querySelector: (s) =>"
        f" ({json.dumps(with_switch)} && s === '.{la.LANGUAGE_SWITCH_CLASS}') ? {{click() {{ presses++; }}}} : null}};"
        "const opened = []; global.window = {location: {href: 'https://genizahsearch.com/search?q=x',"
        " assign(u) { opened.push(u); }}};"
        + la.translated_hebrew_redirect_js() +
        f"const seen = watch; classes.add('translated-rtl'); root.lang = {json.dumps(lang)};"
        "if (seen) { seen(); seen(); }"   # Chrome changes the class and lang: two notices
        "let fallback = null, delays = [];"
        "for (let i = 0; timers.length && i < 1000; i++) { const [fn, ms] = timers.shift();"
        f" if (ms === {la.TRANSLATED_FALLBACK_MS}) {{ fallback = fn; delays.push(ms); }} else fn(); }}"
        "const before = opened.slice(); if (fallback) fallback();"
        "console.log(JSON.stringify({presses, before, after: opened, delays}));"
    )
    return json.loads(subprocess.run([node, '-e', script], capture_output=True, text=True, check=True).stdout)


@pytest.mark.parametrize('lang', ['he', 'iw', 'he-IL'])
def test_a_page_chrome_translates_into_hebrew_presses_the_switch_once(lang):
    """The switch saves the visitor's choice and opens the Hebrew address (tests/
    test_ui_language_per_visitor.py); opening the address alone left a saved English choice, and
    every later page opened in English, was translated and reloaded."""
    seen = _translated(lang)
    assert seen['presses'] == 1
    assert seen['before'] == [], 'the switch opens the page, not the script'
    assert seen['delays'] == [la.TRANSLATED_FALLBACK_MS]
    assert seen['after'] == ['https://genizahsearch.com/search?q=x&lang=he'], 'with no answer: the address'


def test_without_the_switch_the_script_opens_the_hebrew_address_itself():
    seen = _translated('he', with_switch=False)
    assert seen['presses'] == 0 and seen['before'] == []
    assert seen['after'] == ['https://genizahsearch.com/search?q=x&lang=he']


@pytest.mark.parametrize('lang', ['ar', 'fa', 'en'])
def test_a_translation_into_another_language_changes_nothing(lang):
    """Arabic and Persian translations are marked translated-rtl too."""
    assert _translated(lang) == {'presses': 0, 'before': [], 'after': [], 'delays': []}
