# -*- coding: utf-8 -*-
"""The Browse page's side of a pressed line: the script's arithmetic, what it is sent, and its row. The geometry:
``tests/test_line_measure.py``. What a reader sees: ``tests/test_line_measure_browser.py``."""
from __future__ import annotations

import asyncio
import json
import re
import shutil
import subprocess
from html import unescape
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared.fgp_writing import Writing
from shared.line_measure import Block, Line, Page
from shared.word_positions_service import PageLines
from web.components import line_measure
from web.translations import using_language

ROOT = Path(__file__).resolve().parents[1]
PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE"1', p_num=3, total_pages=None, volume_suffix=1)
LINES = [PageLines('nli', 0.75, Page(
    (Line(((0.1, 0.2), (0.5, 0.21)), 0.03, 0.4, 0, 1, 0.05), Line(((0.1, 0.22), (0.2, 0.22)), 0.02, 0.1, 0, 0),
     Line(((0.1, 0.25), (0.5, 0.26)), 0.03, 0.4, 0, 2)), (Block(2, 0.05, 0.4, 0.08),)))]


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')


def test_the_script():
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, str(ROOT / 'tests/js/line_measure_check.js')], capture_output=True,
                          text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize('switch', ['IMAGE_SCALE_ENABLED', 'WORD_POSITIONS_ENABLED'])
def test_nothing_on_the_page_while_either_switch_is_off(monkeypatch, switch):
    assert '/static/js/line_measure.js?v=' in line_measure.head_html()
    monkeypatch.setenv(switch, '0')
    assert line_measure.head_html() == ''
    line_measure.row(PAGE, {})          # draws nothing: there is no page here to draw on


def test_every_word_of_the_row_is_in_both_languages():
    with using_language('en'):
        english = line_measure.row_html('a/"1/3', 'r1')
    with using_language('he'):
        hebrew = line_measure.row_html('a/"1/3', 'r1')
    assert 'data-page="a/&quot;1/3" data-row="r1"' in english
    assert 'data-long="Length {cm} cm"' in english and 'data-lines="{n} lines"' in english
    texts = re.findall(r' data-[a-z]+="([^"]*[ {][^"]*)"', hebrew) + [re.sub('<i class="material-icons.*?</i>|<[^>]*>', ' ', hebrew)]
    assert len(texts) == 9
    for text in texts:
        said = re.sub(r'\{\w+\}|Kraken|PP-OCRv6|B\. Kiessling|isaacmg', '', unescape(text))
        assert not re.search('[A-Za-z]', said), said

    def names(html):
        return sorted(re.findall(r'\{\w+\}', html))
    assert names(english) == names(hebrew)


def test_what_the_script_is_sent():
    sent = line_measure.payload({'from': 'nli'}, 'r1', LINES, [Writing(11, 10.0, 4.04, 90.0, 104.0), Writing(1, None, 3.0, 50.0, 3.0)])
    assert (sent['row'], sent['image']) == ('r1', {'from': 'nli'})
    image = sent['images']['nli']
    assert image['aspect'] == 0.75 and image['blocks'] == [[2, 500, 4000, 800]]
    assert image['lines'][0] == {'p': [1000, 2000, 5000, 2100], 't': 300, 'l': 4000, 'd': 500, 'n': 2}
    # an addition has no next line, nor has the last
    assert [(line['d'], line['n']) for line in image['lines'][1:]] == [(0, -1), (0, -1)]
    assert sent['fgp'] == [[11, 10.0, 4.04, 90.0, 104.0], [1, 0, 3.0, 50.0, 3.0]]


def _sent(monkeypatch, available, lines, writing):
    """What the page's client is told, and what was asked for."""
    asked, scripts = [], []

    def answer(name, value):
        def given(*args, **kwargs):
            asked.append((name, args, kwargs))
            if isinstance(value, Exception):
                raise value
            return value
        return given

    async def here(fn, *args):
        return fn(*args)

    service = SimpleNamespace(is_available=lambda: available, lines=answer('lines', lines))
    monkeypatch.setattr(line_measure, 'get_word_positions_service', lambda: service)
    monkeypatch.setattr(line_measure, 'page_writing', answer('fgp', writing))
    monkeypatch.setattr(line_measure.run, 'io_bound', here)
    asyncio.run(line_measure._send(PAGE, {}, 'r1', SimpleNamespace(run_javascript=scripts.append)))
    return asked, [json.loads(re.search(r'lineMeasure\.set\((.*)\)$', s).group(1)) for s in scripts]


def test_fgps_figures_are_asked_for_only_where_no_lines_are_marked(monkeypatch):
    asked, [told] = _sent(monkeypatch, True, LINES, AssertionError('not asked'))
    assert asked == [('lines', ('990000000010205171', 'IE"1', 3), {})]
    assert told['row'] == 'r1' and list(told['images']) == ['nli'] and told['fgp'] == []
    asked, [told] = _sent(monkeypatch, True, [], [Writing(11, 10.0, 4.0, 90.0, 104.0)])
    assert asked[1] == ('fgp', ('990000000010205171', 3, 0), {'volume_suffix': 1})
    assert told['images'] == {} and told['fgp'] == [[11, 10.0, 4.0, 90.0, 104.0]]


def test_without_the_sidecar_nothing_is_said(monkeypatch):
    assert _sent(monkeypatch, False, LINES, []) == ([], [])


def test_a_failure_says_that_no_lines_are_marked(monkeypatch):
    [told] = _sent(monkeypatch, True, OSError('gone'), [])[1]
    assert (told['images'], told['fgp']) == ({}, [])
