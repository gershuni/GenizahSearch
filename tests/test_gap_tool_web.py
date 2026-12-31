# -*- coding: utf-8 -*-
"""The Browse page's side of the gap tool: the script's arithmetic beside ``shared/gap_letters.py``, what it is
sent, and its row."""
from __future__ import annotations

import asyncio
import hashlib
import json
import random
import re
import shutil
import subprocess
from dataclasses import asdict, replace
from html import unescape
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared import gap_letters
from shared import gap_tool as shared_tool
from shared.genizah_translations import TRANSLATIONS
from shared.word_positions import Fit
from tests.test_gap_letters import WORDS, page as written
from web.components import gap_tool
from web.translations import using_language

ROOT = Path(__file__).resolve().parents[1]
PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE"1', p_num=3, total_pages=None, volume_suffix=1)
IMAGE = {'src': '/api/image?page=3', 'from': 'nli'}


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setenv('GAP_TOOL_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')


def _node(*args, **kwargs):
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, str(ROOT / 'tests/js/gap_tool_check.js'), *args], capture_output=True, text=True,
                          encoding='utf-8', timeout=60, **kwargs)
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_the_script():
    _node()


def test_the_script_counts_as_the_module_does():
    """The same numbers from both, over widths, hands and words of every kind."""
    rng, cases, want = random.Random(7), [], []
    for _ in range(400):
        width, shown = rng.uniform(0, 900), rng.choice(['12', '0', ' .. ', '', ' '.join(rng.sample(WORDS, 3)), "וַיֹּ֥אמֶר ר' [אב]"])
        got = gap_letters.hand_by(width, shown)
        cases.append({'width': width, 'shown': shown})
        want.append(got and {'scale': got[0], 'mix': got[1], 'spread': 1, 'learned': got[2]})
        hand = {'scale': rng.uniform(8, 40), 'mix': rng.uniform(1.1, 1.4), 'spread': rng.uniform(0.9, 1.6), 'learned': rng.choice([0, 0, 7, 30])}
        text = rng.choice(['', '?', 'אָמַר\u05be רַבִּי', 'سلام abc', ' '.join(rng.sample(WORDS, rng.randint(1, 6)))])
        fit = gap_letters.fits(text, width, **hand)
        cases.append({'width': width, 'text': text, 'hand': hand})
        want.append({'in': asdict(gap_letters.letters_in(width, **hand)), 'fits': fit and asdict(fit)})
    got = json.loads(_node('--cases', input=json.dumps({'model': gap_letters.MODEL, 'cases': cases})))
    for case, mine, theirs in zip(cases, want, got, strict=True):
        assert _rounded(theirs) == _rounded(mine), case


def _rounded(value):
    return {k: _rounded(v) for k, v in value.items()} if isinstance(value, dict) else round(value, 6) if isinstance(value, float) else value


def test_nothing_on_the_page_while_it_is_off(monkeypatch):
    assert '/static/js/gap_tool.js?v=' in gap_tool.head_html()
    monkeypatch.setenv('GAP_TOOL_ENABLED', '0')
    assert gap_tool.head_html() == ''
    gap_tool.row(PAGE, {})          # does not draw: there is no page here to draw on


def test_the_font_of_the_typed_words_is_the_sites_own_and_its_licence_is_beside_it(monkeypatch):
    head, folder = gap_tool.head_html(), (gap_tool._STATIC / gap_tool._FONT).parent
    (address, stamp), = re.findall(r"src: url\('/static/([^'?]+)\?v=([0-9a-f]{10})'\) format\('woff2'\)", head)
    font = (gap_tool._STATIC / address).read_bytes()
    assert font[:4] == b'wOF2' and hashlib.sha256(font).hexdigest().startswith(stamp)
    assert "font-family: 'Keter Aram Tsova', 'David'" in head
    assert 'Yoram Gnat' in (folder / 'LICENSE.txt').read_text(encoding='utf-8')
    assert 'Version 2, June 1991' in (folder / 'GPL-2.txt').read_text(encoding='utf-8')
    monkeypatch.setattr(gap_tool, '_FONT', 'fonts/none.woff2')           # without it: the next font of the stack
    assert '@font-face' not in gap_tool.head_html() and '/static/js/gap_tool.js?v=' in gap_tool.head_html()


def test_every_word_of_the_row_is_in_both_languages():
    with using_language('en'):
        english = gap_tool.row_html('a"b', 'r1')
    with using_language('he'):
        hebrew = gap_tool.row_html('a"b', 'r1')
    assert 'data-page="a&quot;b" data-row="r1"' in english
    assert json.loads(unescape(re.search('data-model="([^"]*)"', hebrew).group(1))) == json.loads(json.dumps(gap_letters.MODEL))
    seen = ' '.join(re.findall(r'(?:aria-label|title|data-(?:%s))="([^"]*)"' % '|'.join(gap_tool.WORDS), hebrew))
    seen += re.sub(r'<i class="material-icons.*?</i>|<[^>]*>', '', hebrew)
    left = re.sub(r'\{\w+\}|\bDelete\b|&\w+;', '', seen)
    assert not re.search('[A-Za-z]', left), left
    assert set(gap_tool.WORDS.values()) <= set(TRANSLATIONS)
    for text in gap_tool.WORDS.values():
        assert re.findall(r'\{\w+\}', text) == re.findall(r'\{\w+\}', TRANSLATIONS[text])


def _hand(place=lambda x, y: (x / 2100, y / 2100)):
    return gap_letters.hand_of(written([20] * 6)[0], place)


def test_what_the_script_is_sent():
    hand = _hand()
    told = gap_tool.payload(IMAGE, 'r1', {'nli': (0.75, hand)})
    assert (told['row'], told['image']) == ('r1', IMAGE)
    image = told['images']['nli']
    assert image['aspect'] == 0.75 and len(image['lines']) == 6 and len(image['words']) == 48
    assert image['lines'][0]['s'] == pytest.approx(hand.lines[0].scale * 10000, abs=0.01)
    assert image['lines'][0]['p'][:2] == [round(v * 10000) for v in hand.lines[0].middle[0]]
    assert image['words'][-1][-1] == 5 and len(image['words'][-1]) == 9
    assert image['said'] == [word for _outline, _line, word in hand.words] and image['loose'] is False
    assert gap_tool.payload(IMAGE, 'r1', {})['images'] == {}


def _service(monkeypatch, rows, available=True, editions=()):
    asked = []

    def by_text(*page):
        asked.append(page)
        return list(editions)
    monkeypatch.setattr(shared_tool, 'get_fgp_service', lambda: SimpleNamespace(
        get_fgp_sources_for_fragment=lambda sys_id: [{'content': f'of {sys_id}'}, {'content': None}]))

    def readings(*page):
        asked.append(page)
        return rows
    monkeypatch.setattr(shared_tool, 'get_word_positions_service', lambda: SimpleNamespace(
        is_available=lambda: available, readings=readings, editions=by_text))
    return asked


def test_the_hand_is_found_on_each_image_the_page_may_show(monkeypatch):
    """In shares of that image's width: a crop of half the photograph shows letters twice as wide."""
    reading = written([20] * 6)[0]
    whole, half = Fit.same_photo(2100, 1400), Fit(1 / 1050, 0, -1, 0, 1 / 1400, 0, 0.75)
    asked = _service(monkeypatch, [('cambridge', whole, reading), ('nli', half, reading), ('nli', half, written([20] * 3)[0])])
    found = gap_tool._find(PAGE)
    assert asked[0] == ('990000000010205171', 'IE"1', 3) and list(found) == ['cambridge', 'nli']
    assert found['nli'][0] == 0.75
    assert found['nli'][1].lines[0].scale == pytest.approx(2 * found['cambridge'][1].lines[0].scale, rel=0.01)


def test_a_page_without_an_automatic_reading_is_measured_by_an_editions_words(monkeypatch):
    """Its transcription is known, and where its words are: the reader is not asked for them."""
    whole = Fit.same_photo(2100, 1400)
    asked = _service(monkeypatch, [('nli', whole, written([20] * 2)[0])], editions=[('nli', whole, replace(written([20] * 6)[0], origin='fgp'))])
    hand = gap_tool._find(PAGE)['nli'][1]
    assert len(hand.lines) == 6 and hand.loose
    page = ('990000000010205171', 'IE"1', 3)
    assert asked == [page, (*page, ['of 990000000010205171', ''])]


def test_an_image_without_an_automatic_reading_has_an_editions_words_though_another_image_has_one(monkeypatch):
    """The images of a page may be of different photographs. One that was read keeps its own reading."""
    whole, read, placed = Fit.same_photo(2100, 1400), written([20] * 5)[0], replace(written([20] * 6)[0], origin='fgp')
    _service(monkeypatch, [('nli', whole, read)], editions=[('cambridge', whole, placed), ('nli', whole, placed)])
    found = gap_tool._find(PAGE)
    assert {provider: (len(hand.lines), hand.loose) for provider, (_aspect, hand) in found.items()} == {
        'nli': (5, False), 'cambridge': (6, True)}


@pytest.mark.parametrize('why', ['the words are off', 'no sidecar', 'an error'])
def test_the_script_is_told_there_is_no_hand(monkeypatch, why):
    """Told, not left waiting: it then asks the reader to show one."""
    _service(monkeypatch, None, available=why != 'no sidecar')
    if why == 'the words are off':
        monkeypatch.delenv('WORD_POSITIONS_ENABLED')
    scripts = []

    async def here(fn, *args):
        return fn(*args)
    monkeypatch.setattr(gap_tool.run, 'io_bound', here)
    asyncio.run(gap_tool._send(PAGE, IMAGE, 'r1', SimpleNamespace(run_javascript=scripts.append)))
    [script] = scripts
    told = json.loads(re.search(r'gapTool\.set\((\{.*\})\)', script).group(1))
    assert told == {'row': 'r1', 'image': IMAGE, 'images': {}}
