# -*- coding: utf-8 -*-
"""The Browse page's side of the word places: the script's pure parts, what it is sent, and the hooks."""
from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared.word_positions import LINE, WORD, Mark
from shared.word_positions_service import KRAKEN_BY, Overlay
from web.components import word_positions as wp
from web.components.image_resolution import preview_url, resolve_image_url

ROOT = Path(__file__).resolve().parents[1]
BOX = ((0.1, 0.2), (0.3, 0.2), (0.3, 0.25), (0.1, 0.25))


@pytest.fixture(autouse=True)
def _the_websites_default(monkeypatch):
    """Off when the switch is unset. A desktop window of an earlier test in the same process sets it on."""
    monkeypatch.setattr('shared.word_positions_service._on_when_unset', False)


def overlay(marks, provider='nli', origin='kraken'):
    return Overlay(provider=provider, origin=origin, aspect=0.75, marks=marks)


@pytest.mark.parametrize('check', ['word_positions_check.js', 'word_positions_image_check.js'])
def test_the_script(check):
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, str(ROOT / 'tests/js' / check)], capture_output=True,
                          text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr


SYS = '990000000010205171'
SCANS = [{'fl_id': str(n)} for n in range(11, 17)]


@pytest.mark.parametrize('of, page, expected', [
    ({'is_oxford': True, 'oxford_image_url':
        'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_2a.jpg'}, {'p_num': 3}, 'oxford'),
    ({'external_provider': 'manchester', 'cambridge_images': SCANS,
      'volumes': [{'suffix': 1, 'transcription_pages': 4}, {'suffix': 2, 'transcription_pages': 2}]},
     {'p_num': 1, 'volume_suffix': 2}, 'manchester'),
    ({'external_provider': 'katz', 'cambridge_images': SCANS, 'fl_id': '15'}, {'p_num': 2}, 'katz'),
    ({'external_provider': 'katz', 'cambridge_images': SCANS, 'fl_id': '15', 'source_user_override': True},
     {'p_num': 2}, 'nli'),
    ({'external_provider': 'jts', 'cambridge_images': SCANS}, {'p_num': 3}, 'jts'),
    ({}, {'p_num': 3, 'volume_suffix': 2}, 'nli'),
])
def test_the_script_knows_the_image_browse_chose(of, page, expected):
    """However the library numbers its images; and no image of the page before or after."""
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')

    def chosen(p_num):
        at = SimpleNamespace(sys_id=SYS, **{'volume_suffix': 1, **page, 'p_num': p_num})
        asked = {**of}
        if 'fl_id' in asked:
            asked['fl_id'] = str(int(asked['fl_id']) + p_num - page['p_num'])
        if 'oxford_image_url' in asked:
            asked['oxford_image_url'] = asked['oxford_image_url'].replace('_2a', f'_{p_num}a')
        resolved = resolve_image_url(sys_id=SYS, p_num=p_num, volume_suffix=at.volume_suffix,
                                     nli_circuit_open=False, **asked)
        return wp.page_image(at, resolved)
    image, following = chosen(page['p_num']), chosen(page['p_num'] + 1)
    assert image['from'] == expected and image['src'] != following['src']
    if expected == 'oxford':
        assert image['src'].startswith('/api/bodleian_image/full/')
    if expected == 'manchester':
        assert '?page=4&' in image['src'], 'counted across the volumes'
    addresses = ['https://genizahsearch.com' + image['src'], preview_url(image['src']) or image['src'], following['src']]
    run = subprocess.run(
        [node, '-e', 'const [script, image, all] = process.argv.slice(1).map((v, i) => i ? JSON.parse(v) : v);'
         'console.log(JSON.stringify(all.map((src) => require(script).providerOf(src, image, {}, "own"))));',
         str(ROOT / 'web/static/js/word_positions.js'), json.dumps(image), json.dumps(addresses)],
        capture_output=True, text=True, encoding='utf-8', timeout=60)
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout) == [expected, expected, None]


@pytest.mark.parametrize('library, later', [('cambridge', None), ('jts', None), ('manchester', 'manchester'), ('nli', 'nli')])
def test_a_later_volumes_image_is_known_only_where_the_address_counts_volumes(library, later):
    resolved = {'img_url': f'/api/{library}_image/{SYS}?page=2', 'active_source': library}
    assert wp.page_image(SimpleNamespace(volume_suffix=1), resolved)['from'] == library
    assert wp.page_image(SimpleNamespace(volume_suffix=2), resolved)['from'] == later


def test_the_website_says_whose_image_it_sent(monkeypatch):
    """The script reads the same name; a stand-in and an outage say nothing."""
    from fastapi import Response

    from web import api
    monkeypatch.setattr(api, 'IMAGE_HTTP_MAX_AGE', 604800)

    def said(route='nli_image_by_sysid', status=200, kind='image/jpeg', **headers):
        def answer():
            return Response(b'x', status, {name.replace('_', '-'): value for name, value in headers.items()}, kind)
        answer.__name__ = route
        return api._image_cache_headers(answer)().headers.get('server-timing')
    assert said() == 'page-image;desc="own"'
    assert said('cambridge_image', x_image_fallback_source='nli') == 'page-image;desc="nli"'
    assert said(cache_control='no-store') is None
    assert said('cambridge_image', x_image_by_position='1') is None
    assert said('cambridge_image', x_image_fallback_source='nli', cache_control='no-store') is None
    assert said(status=404) is None and said(kind='text/plain') is None
    assert said('oxford_image') is None, 'it answers a page it lacks with another leaf'
    assert "=== 'page-image'" in (ROOT / 'web/static/js/word_positions.js').read_text(encoding='utf-8')


def test_payload_counts_in_the_browsers_units():
    text = 'א \U0001F600ב\nגד הו'
    sent = wp.payload(text, [overlay([Mark(2, 4, WORD, BOX), Mark(8, 10, LINE, BOX)])], {'page': 2})
    assert sent['lines'] == [5, 5]
    assert sent['image'] == {'page': 2}
    places = sent['images']['nli']
    assert places['aspect'] == 0.75
    assert places['marks'] == [[0, 2, 5, 0, [1000, 2000, 3000, 2000, 3000, 2500, 1000, 2500]],
                               [1, 3, 5, 1, [1000, 2000, 3000, 2000, 3000, 2500, 1000, 2500]]]


def test_no_places_send_nothing():
    assert wp.payload('אב', [], {}) is None


def test_the_credit_names_every_source_used():
    kraken, fgp = overlay([]), overlay([], 'katz', 'fgp')
    first, second = wp.credit([kraken]).split('\n')
    assert wp.tr(KRAKEN_BY[0]) in first and 'Kiessling' in first and second == wp.tr(KRAKEN_BY[1]) and 'isaacmg' in second
    assert 'Kraken' not in wp.credit([fgp])
    assert wp.credit([kraken, fgp]).count('\n') == 2


def test_off_adds_nothing_to_the_page(monkeypatch):
    monkeypatch.delenv('WORD_POSITIONS_ENABLED', raising=False)
    assert wp.head_html() == ''
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    assert re.search(r'/static/js/word_positions\.js\?v=[0-9a-f]{10}" defer', wp.head_html())


def test_browse_calls_every_hook():
    """The text pane tells the component each text it draws, at the one place that draws it."""
    source = (ROOT / 'web/pages/browse.py').read_text(encoding='utf-8')
    draws = source[source.index('def render_text_content('):]
    assert draws.index('word_places.show(text)') < draws.index("shown = text_view['html']")
    for hook in ('word_positions.head_html()', 'word_positions.WordPlaces(', 'word_places.switch()'):
        assert source.count(hook) == 1, hook


def test_quick_view_calls_every_hook():
    """In the search and in Browse by Identification's window, which is Quick View too: its text and
    image, in both layouts, and the dialog's end."""
    source = (ROOT / 'web/pages/search_results.py').read_text(encoding='utf-8')
    draws = source[source.index('def render_text_section('):]
    assert draws.index('word_places.show(source_text)') < draws.index('_reveal_first_match(text_content_container')
    for hook, times in (('word_positions.WordPlaces(', 1), ('_word_places(text_content_container)', 1),
                        ('_word_places(_fs_text, display_text)', 1), ('word_places.switch()', 1),
                        ('word_places.image(chosen)', 1), (' _drop_word_places()\n', 3)):
        assert source.count(hook) == times, hook
    from web.pages.quick_view_bars import viewer_head_html
    assert 'word_positions.js' not in viewer_head_html()      # off, as in the tests
    window = (ROOT / 'web/pages/catalog_window.py').read_text(encoding='utf-8')
    search = (ROOT / 'web/pages/search.py').read_text(encoding='utf-8')
    assert 'viewer_head_html()' in window and 'viewer_head_html()' in search


def _sent(monkeypatch, where):
    """What the page is told when a text with places is shown in a pane."""
    import asyncio
    from types import SimpleNamespace
    told = []

    class Client:
        run_javascript = staticmethod(told.append)
        __enter__ = __exit__ = lambda self, *_a: None

    async def here(find):
        return find()
    monkeypatch.setattr(wp.run, 'io_bound', here)
    monkeypatch.setattr(wp, 'get_word_positions_service', lambda: SimpleNamespace(overlays=lambda *_a: ['one']))
    monkeypatch.setattr(wp, 'payload', lambda *_a: {'lines': [5], 'images': {}})
    monkeypatch.setattr(wp, 'safe_user_get', lambda _key, default=None: default)
    pane = SimpleNamespace(html_id='c7', client=Client(), is_deleted=False, props=lambda *_a, **_k: None)
    places = wp.WordPlaces(SimpleNamespace(sys_id='1', volume_ie='IE2', p_num=1), {}, pane, where)
    places._image = {}
    asyncio.run(places._find(places._asked, 'a text'))
    return json.loads(re.search(r'wordPositions\.show\((\{.*?\})\); ', told[-1]).group(1))


def test_quick_views_panes_go_with_the_places(monkeypatch):
    """The script is told where Quick View draws; Browse's places say nothing of it."""
    assert 'where' not in _sent(monkeypatch, None)
    assert _sent(monkeypatch, wp.QUICK_VIEW)['where'] == {
        'text': '#c7', 'image': '.adv-image-container img.adv-zoomable-image', 'frame': '.adv-image-container',
        'viewer': 'advViewer'}
    script = (ROOT / 'web/static/js/word_positions.js').read_text(encoding='utf-8')
    assert "closest('.image-container')" not in script and 'window.manuscriptViewer' not in script
    assert all(f'S.where.{key}' in script for key in ('text', 'image', 'frame', 'viewer'))


def test_units_agree_with_the_script():
    script = (ROOT / 'web/static/js/word_positions.js').read_text(encoding='utf-8')
    assert f'var UNIT = {wp.UNIT};' in script


def test_the_script_draws_by_the_desktops_rules():
    """The line's band and how much a word grows: the same numbers in both apps."""
    from shared.word_positions import growth, line_band
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    level = [[300, 10, 350, 30], [200, 14, 290, 34], [100, 18, 190, 38]]
    bands = [(level, 1), (level + [[300, 60, 350, 80]], 0), ([[900, 10, 990, 30]] + level, 0), (level[:1], 0),
             ([[0, 0, 20, 20], [30, 18, 50, 38]], 0)]
    sizes = [(40, 14, 700, 2.5), (120, 60, 700, 2.5), (600, 20, 700, 4), (0, 0, 10, 2), (80, 100, 700, 1.5)]
    done = subprocess.run(
        [node, '-e', 'const [script, bands, sizes] = process.argv.slice(1).map((v, i) => i ? JSON.parse(v) : v);'
                     'const W = require(script); console.log(JSON.stringify(['
                     'bands.map((b) => W.lineBand(...b)), sizes.map((s) => W.growth(...s))]))',
         str(ROOT / 'web/static/js/word_positions.js'), json.dumps(bands), json.dumps(sizes)],
        capture_output=True, text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr
    drawn, grown = json.loads(done.stdout)
    for (boxes, at), band in zip(bands, drawn):
        assert band == pytest.approx([v for point in line_band(boxes, at) for v in point])
    assert grown == pytest.approx([growth(*s) for s in sizes])
    assert growth(40, 14, 700, 2.5) == 2.5 and growth(80, 100, 700, 1.5) == 1.0


def test_the_band_leaves_out_what_is_not_on_the_words_line():
    from shared.word_positions import line_band
    line = [(300, 10, 350, 30), (200, 10, 290, 30)]
    alone = line_band(line, 0)
    assert line_band(line + [(100, 60, 190, 80)], 0) == alone               # the next line of the page
    assert line_band([(900, 10, 990, 30)] + line, 1) == alone               # another column
    assert min(x for x, _ in alone) < 200 and max(x for x, _ in alone) > 350


@pytest.mark.parametrize('saved', [None, 'x', {}, {'enlarge': 'huge', 'zoom': True, 'line': 1}, {'zoom': 90}])
def test_a_setting_that_is_no_choice_is_the_default(saved):
    from shared.word_positions import Look
    assert Look.of(saved) == Look() == Look('no', 2.5, True)
    assert Look.of(Look('corner', 4.0, False).saved()) == Look('corner', 4.0, False)
