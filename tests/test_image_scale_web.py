# -*- coding: utf-8 -*-
"""The Browse page's side of the scale bar: the script's arithmetic, what it is sent, and its row."""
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

from shared.genizah_translations import TRANSLATIONS
from shared.image_scale import PhotoSize
from web.components import image_scale
from web.translations import using_language

ROOT = Path(__file__).resolve().parents[1]
PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE"1', p_num=3, total_pages=None, volume_suffix=2)


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')


def test_the_script():
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, str(ROOT / 'tests/js/image_scale_check.js')], capture_output=True,
                          text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr


def test_nothing_on_the_page_while_it_is_off(monkeypatch):
    assert '/static/js/image_scale.js?v=' in image_scale.head_html()
    assert image_scale.image_attr(PAGE) == 'data-scale-page="990000000010205171/IE&quot;1/3"'
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    assert (image_scale.head_html(), image_scale.image_attr(PAGE)) == ('', '')
    image_scale.row()          # neither draws: there is no page here to draw on
    image_scale.credit()
    image_scale.show(PAGE)


def test_every_word_of_the_row_is_in_both_languages():
    with using_language('en'):
        english = image_scale.row_html()
    with using_language('he'):
        hebrew = image_scale.row_html()
    assert 'data-cm="cm"' in english and 'data-cm="ס&quot;מ"' in hebrew
    assert 'קנה מידה: {length}' in hebrew
    text = unescape(re.sub(r'<i class="material-icons.*?</i>|<[^>]*>', '', hebrew))
    assert not re.search('[A-Za-z]', text), text
    assert TRANSLATIONS['Scale: FGP measurements'] == 'קנה מידה: מדידות FGP'
    assert re.sub('data-[a-z]+="[^"]*"|(aria-label|title)="[^"]*"|>[^<]*<', '', english) == \
           re.sub('data-[a-z]+="[^"]*"|(aria-label|title)="[^"]*"|>[^<]*<', '', hebrew)


def _sent(monkeypatch, answer):
    asked, scripts = [], []

    def size(*args, **kwargs):
        asked.append((args, kwargs))
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def here(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(image_scale, 'page_photo_size', size)
    monkeypatch.setattr(image_scale.run, 'io_bound', here)
    asyncio.run(image_scale._show(PAGE, SimpleNamespace(run_javascript=scripts.append)))
    [script] = scripts
    return asked, json.loads(re.search(r'imageScale\.show\((\{.*?\})\);', script).group(1))


def test_the_script_is_told_the_photographs_size(monkeypatch):
    asked, told = _sent(monkeypatch, PhotoSize(198.9234, 177.1))
    assert asked == [(('990000000010205171', 3, 0), {'volume_suffix': 2})]
    assert told == {'page': '990000000010205171/IE"1/3', 'size': {'w': 198.92, 'h': 177.1}}


@pytest.mark.parametrize('answer', [None, OSError('no sidecar')])
def test_the_script_is_told_there_is_none(monkeypatch, answer):
    """Told, not left waiting: the tool then says so and offers the scale by hand."""
    assert _sent(monkeypatch, answer)[1]['size'] is None
