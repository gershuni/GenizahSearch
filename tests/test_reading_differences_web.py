# -*- coding: utf-8 -*-
"""Browse's marks of the words no other automatic reading has (web/components/reading_differences.py): the
script's pure parts, what it is sent, and the hooks. Made-up words only."""
from __future__ import annotations

import asyncio
import json
import re
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared import reading_differences as shared_part
from tests.test_reading_differences import DICTA_TEXT, KRAKEN_TEXT, READINGS, V08_TEXT
from web.components import reading_differences as rd

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setenv('READING_DIFFERENCES_ENABLED', '1')
    monkeypatch.setattr(rd, 'tr', str)


def test_the_script():
    node = shutil.which('node')
    if not node:
        pytest.skip('node is not installed')
    done = subprocess.run([node, str(ROOT / 'tests/js/reading_differences_check.js')], capture_output=True,
                          text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr


def test_what_the_script_is_sent():
    sent = rd.payload(DICTA_TEXT, shared_part.differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT]))
    assert sent['lines'] == [len(line) for line in DICTA_TEXT.split('\n')]
    assert [(word[0], word[3], DICTA_TEXT.split('\n')[word[0]][word[1]:word[2]]) for word in sent['words']] == [
        (0, 0, 'חדש'), (0, 1, ' '), (1, 0, 'כלממ')]
    assert sent['words'][0][4] == [['MiDRASH-Dicta', '', [['חדש', 0]]], ['MiDRASH-v0.8, Kraken', 'no word here', []]]
    assert sent['words'][2][4][1] == ['MiDRASH-v0.8', '', [['כלמ', 0], ['נ', 1]]]
    assert 'PP-OCRv6' in sent['say']['credit'] and 'Kiessling' in sent['say']['credit'] and 'isaacmg' in sent['say']['credit']


def test_places_in_a_line_are_counted_as_the_browser_counts():
    text = DICTA_TEXT.replace('טיכל', '\U0001F600 טיכל')
    found = shared_part.differences(text, {shared_part.DICTA: text, shared_part.V08: V08_TEXT}, [KRAKEN_TEXT])
    sent = rd.payload(text, found)
    first = text.split('\n')[0]
    row, start, end = sent['words'][0][:3]
    assert sent['lines'][0] == len(first) + 1
    assert first.encode('utf-16-le')[2 * start:2 * end].decode('utf-16-le') == 'חדש'


@pytest.mark.parametrize('name', ['READING_DIFFERENCES_ENABLED', 'WORD_POSITIONS_ENABLED'])
def test_off_adds_nothing_to_the_page(monkeypatch, name):
    assert re.search(r'/static/js/reading_differences\.js\?v=[0-9a-f]{10}" defer', rd.head_html())
    monkeypatch.setenv(name, '0')
    assert rd.head_html() == ''


class _Client:
    def __init__(self):
        self.told = []
        self.run_javascript = self.told.append

    __enter__ = __exit__ = lambda self, *_a: None


def _made(monkeypatch, found='found', kept=False):
    """A pane's marks with *found* as what the comparison gives, and what the page is told."""
    client, asked, tasks = _Client(), [], []

    async def here(find, *of):
        asked.append(of)
        return found
    monkeypatch.setattr(rd.run, 'io_bound', here)
    monkeypatch.setattr(rd.background_tasks, 'create', lambda task, name: tasks.append(task))
    monkeypatch.setattr(rd, 'payload', lambda text, _found: {'of': text[:4]})
    monkeypatch.setattr(rd, 'safe_user_get', lambda key, default=None: kept if key == rd.SETTING else default)
    monkeypatch.setattr(rd, '_line', lambda _pane: None)
    page = SimpleNamespace(sys_id='990', volume_ie='IE1', p_num=2, text=V08_TEXT, reading={'text': DICTA_TEXT})
    made = rd.ReadingDifferences(page, SimpleNamespace(client=client, is_deleted=False))
    return made, client.told, asked, tasks


def test_a_text_is_compared_and_the_page_is_told(monkeypatch):
    made, told, asked, tasks = _made(monkeypatch)
    made.show(DICTA_TEXT)
    asyncio.run(tasks.pop())
    assert asked == [('990', 'IE1', 2, DICTA_TEXT, V08_TEXT, DICTA_TEXT, 'MiDRASH-Dicta')]
    assert 'clear()' in told[0] and 'setOn(false)' in told[1] and 'show({"of":"אבגד"})' in told[1]
    made.show(DICTA_TEXT)                       # the line numbers draw the same text again
    assert not tasks and len(told) == 2


def test_the_marks_are_on_until_the_reader_turns_them_off(monkeypatch):
    """Marked at first, in both apps; the reader's own choice is kept."""
    asked = {}
    monkeypatch.setattr(rd, 'safe_user_get', lambda key, default=None: asked.setdefault(key, default))
    monkeypatch.setattr(rd, '_line', lambda _pane: None)
    page = SimpleNamespace(sys_id='990', volume_ie='IE1', p_num=2, text='', reading=None)
    assert rd.ReadingDifferences(page, SimpleNamespace(client=None))._on is True and asked == {rd.SETTING: True}


def test_an_edition_is_not_compared_and_takes_the_marks_away(monkeypatch):
    made, told, asked, tasks = _made(monkeypatch)
    made.show('an edition')
    assert not tasks and not asked and told == ['window.readingDifferences && window.readingDifferences.clear()']


@pytest.mark.parametrize('text', [None, ''])
def test_a_page_without_a_text_clears_what_the_page_before_left(monkeypatch, text):
    made, told, _asked, tasks = _made(monkeypatch)
    made.show(text)
    made.show(text)
    assert not tasks and told == ['window.readingDifferences && window.readingDifferences.clear()']


def test_the_answer_for_a_text_no_longer_on_show_is_dropped(monkeypatch):
    made, told, _asked, tasks = _made(monkeypatch)
    made.show(DICTA_TEXT)
    made.show('an edition')
    asyncio.run(tasks.pop())
    assert not [js for js in told if 'show(' in js]


def test_nothing_is_told_where_nothing_can_be_said(monkeypatch):
    made, told, _asked, tasks = _made(monkeypatch, found=None)
    made.show(V08_TEXT)
    asyncio.run(tasks.pop())
    assert not [js for js in told if 'show(' in js]


def test_a_page_with_no_newer_reading_is_asked_too(monkeypatch):
    made, _told, _asked, tasks = _made(monkeypatch)
    made._dicta = ''
    made.show(V08_TEXT)
    asyncio.run(tasks.pop())
    made.show('')
    assert not tasks


def test_browse_calls_every_hook():
    """The text pane tells the component each text it draws, at the one place that draws it."""
    source = (ROOT / 'web/pages/browse.py').read_text(encoding='utf-8')
    draws = source[source.index('def render_text_content('):]
    assert draws.index('word_places.show(text)') < draws.index("shown = text_view['html']")
    for hook in ('reading_differences.head_html()', 'word_places = reading_differences.TextMarks(page, text_container, word_positions.WordPlaces(',
                 'word_places.switch()'):
        assert source.count(hook) == 1, hook


def test_the_word_places_and_the_marks_are_told_together(monkeypatch):
    """Browse holds both as one; the word places' button comes first."""
    told = []

    class Marks:
        def __init__(self, name, *of):
            self.name, self.of = name, of

        def switch(self):
            told.append((self.name, 'switch'))

        def show(self, text):
            told.append((self.name, text))
    monkeypatch.setattr(rd, 'ReadingDifferences', lambda page, pane: Marks('differences', page, pane))
    both = rd.TextMarks('page', 'pane', Marks('places'))
    assert both._marks[1].of == ('page', 'pane')
    both.switch()
    both.show(V08_TEXT)
    assert told == [('places', 'switch'), ('differences', 'switch'), ('places', V08_TEXT), ('differences', V08_TEXT)]


def test_the_labels_are_in_both_languages():
    from shared.genizah_translations import TRANSLATIONS
    source = (ROOT / 'web/components/reading_differences.py').read_text(encoding='utf-8')
    said = re.findall(r"tr\('([^']+)'\)", source)
    assert len(set(said)) == 11 and all(re.search('[א-ת]', TRANSLATIONS[text]) for text in said)
    window = (ROOT / 'desktop/reading_differences.py').read_text(encoding='utf-8')
    assert set(re.findall(r'tr\("([^"]+)"\)', window)) == set(said), 'the same words in both apps'


def test_the_json_goes_into_a_script_whole(monkeypatch):
    made, told, _asked, tasks = _made(monkeypatch)
    monkeypatch.setattr(rd, 'payload', lambda *_a: {'words': [[0, 1, 2, 0, [['a', '', [['א"\\ב', 1]]]]]]})
    made.show(DICTA_TEXT)
    asyncio.run(tasks.pop())
    sent = re.search(r'readingDifferences\.show\((\{.*\})\); \}', told[-1]).group(1)
    assert json.loads(sent)['words'][0][4][0][2] == [['א"\\ב', 1]]
