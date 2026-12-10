# -*- coding: utf-8 -*-
"""The text a page sends to Parallels Search (web/parallels_handoff.py).

Browse's "search for parallels" put a page's text in the address (``/parallels?text=``), and a
long page made a request line nginx refused (HTTP 414, Request-URI Too Large). The text is now kept
in this browser's user storage and the address names it (``/parallels?handoff=<id>``). The page
reading it is driven in tests/render_smoke/test_parallels_handoff_render_smoke.py.
"""
from __future__ import annotations

import ast
import pathlib
from urllib.parse import parse_qs, urlparse

import pytest

from web import parallels_handoff as handoff

ROOT = pathlib.Path(__file__).resolve().parent.parent
PAGE = 'שמדליקין בו על גבי דבר שאין מדליקין בו אין מדליקין בו . ' * 60   # 3,300 characters
REQUEST_LINE_MAX = 8192                                               # nginx: one 8 KB buffer


@pytest.fixture
def storage(monkeypatch):
    """This browser's user storage, as a dict; ``refuse`` makes every write fail."""
    store = {}
    flags = {'refuse': False}

    def _get(key, default=None):
        return store.get(key, default)

    def _set(key, value):
        if flags['refuse']:
            return False
        store[key] = value
        return True
    monkeypatch.setattr(handoff, 'safe_user_get', _get)
    monkeypatch.setattr(handoff, 'safe_user_set', _set)
    store['flags'] = flags
    return store


def _id(address):
    assert address.startswith('/parallels?handoff='), address
    return parse_qs(urlparse(address).query)['handoff'][0]


def test_a_long_page_is_kept_whole_and_the_address_is_short(storage):
    address = handoff.stage_parallels_text(PAGE)
    assert len(address) < 40, address
    assert handoff.taken_parallels_text(_id(address)) == handoff.HandedText(PAGE, 0)


def test_a_reload_finds_the_same_text(storage):
    """Reading does not take the text away: the reload of the same address shows it again."""
    hid = _id(handoff.stage_parallels_text(PAGE))
    assert handoff.taken_parallels_text(hid).text == PAGE
    assert handoff.taken_parallels_text(hid).text == PAGE


def test_two_tabs_each_find_their_own_text(storage):
    first = _id(handoff.stage_parallels_text('first page text here'))
    second = _id(handoff.stage_parallels_text('second page text here'))
    assert first != second
    assert handoff.taken_parallels_text(first).text == 'first page text here'
    assert handoff.taken_parallels_text(second).text == 'second page text here'


def test_the_same_text_again_keeps_one_copy_under_its_id(storage):
    first = _id(handoff.stage_parallels_text(PAGE))
    handoff.stage_parallels_text('another text')
    again = _id(handoff.stage_parallels_text(PAGE))
    assert again == first
    texts = [e['text'] for e in storage[handoff.HANDOFF_KEY]['entries']]
    assert texts == ['another text', PAGE]


def test_only_the_last_few_are_kept(storage):
    ids = [_id(handoff.stage_parallels_text(f'text number {n}')) for n in range(5)]
    assert len(storage[handoff.HANDOFF_KEY]['entries']) == handoff.HANDOFF_MAX == 3
    assert [handoff.taken_parallels_text(i) is not None for i in ids] == [False, False, True, True, True]


def test_a_text_older_than_a_day_is_gone(storage, monkeypatch):
    hid = _id(handoff.stage_parallels_text(PAGE))
    later = handoff.time.time() + handoff.HANDOFF_MAX_AGE + 1
    monkeypatch.setattr(handoff.time, 'time', lambda: later)
    assert handoff.taken_parallels_text(hid) is None


def test_a_very_long_text_is_cut_and_says_how_long_it_was(storage):
    whole = 'א' * (handoff.HANDOFF_TEXT_MAX + 5000)
    handed = handoff.taken_parallels_text(_id(handoff.stage_parallels_text(whole)))
    assert handed == handoff.HandedText(whole[:handoff.HANDOFF_TEXT_MAX], len(whole))


def test_a_big_text_pushes_the_older_ones_out(storage):
    """The kept texts hold no more than HANDOFF_TEXT_MAX characters between them."""
    small = _id(handoff.stage_parallels_text('a small text'))
    big = _id(handoff.stage_parallels_text('ב' * handoff.HANDOFF_TEXT_MAX))
    assert handoff.taken_parallels_text(small) is None
    assert handoff.taken_parallels_text(big) is not None


@pytest.mark.parametrize('hid', [None, '', 'short', '../../etc', 'x' * 40, 'not an id!', 123])
def test_anything_but_a_kept_id_finds_nothing(storage, hid):
    handoff.stage_parallels_text(PAGE)
    assert handoff.taken_parallels_text(hid) is None


@pytest.mark.parametrize('kept', [None, 'text', [], {'entries': []},
                                  {'schema_version': 2, 'entries': [{'id': 'abcdefghij', 'text': 't', 'at': 0}]},
                                  {'schema_version': 1, 'entries': ['x', {'id': 'abcdefghij'}]}])
def test_a_malformed_store_finds_nothing_and_is_replaced(storage, kept):
    storage[handoff.HANDOFF_KEY] = kept
    assert handoff.taken_parallels_text('abcdefghij') is None
    hid = _id(handoff.stage_parallels_text(PAGE))
    assert handoff.taken_parallels_text(hid).text == PAGE


def test_nothing_to_send_keeps_nothing(storage):
    assert handoff.stage_parallels_text('') is None
    assert handoff.stage_parallels_text('   \n') is None
    assert handoff.stage_parallels_text(None) is None
    assert handoff.HANDOFF_KEY not in storage


def test_where_the_storage_refuses_the_link_carries_what_an_address_can_hold(storage):
    storage['flags']['refuse'] = True
    address = handoff.parallels_address(PAGE)
    assert address.startswith('/parallels?text=')
    assert len(address) + len('GET  HTTP/1.1\r\n') <= REQUEST_LINE_MAX
    assert PAGE.startswith(parse_qs(urlparse(address).query)['text'][0])


def test_the_address_goes_through_the_storage_when_it_can(storage):
    address = handoff.parallels_address(PAGE)
    assert handoff.taken_parallels_text(_id(address)).text == PAGE


def test_the_parallels_link_fits_the_servers_request_line():
    """The fallback link (shared/edition_target.py::parallels_url). The 2,000 *characters* it cut
    to were 12 KB of Hebrew encoded (six characters a letter) and nginx refused them; the cut is
    now on the encoded size, whole characters at a time."""
    from shared.edition_target import PARALLELS_URL_ENCODED_LIMIT, parallels_url
    assert PARALLELS_URL_ENCODED_LIMIT == 6000
    request_line = len('GET  HTTP/1.1\r\n')
    for long_text in ('שלום עליכם רבותי ' * 400,               # Hebrew: six characters a letter
                      'א' * 5000,                                # Hebrew with no spaces
                      'Shalom aleichem rabbotai ' * 400,         # Latin: one character a letter
                      "שמ' בן גמ' 'ה'\n" * 500):                 # quotes and new lines: three each
        url = parallels_url(long_text)
        assert url.startswith('/parallels?text=')
        assert len(url) + request_line <= REQUEST_LINE_MAX, len(url)
        sent = parse_qs(urlparse(url).query)['text'][0]
        assert long_text.startswith(sent) and len(sent) > 900, len(sent)
        assert len(url) > PARALLELS_URL_ENCODED_LIMIT - 12         # cut at the limit, not short of it
    latin = parse_qs(urlparse(parallels_url('Shalom aleichem ' * 400)).query)['text'][0]
    assert len(latin) > 4000                                      # Latin text carries more letters
    assert parse_qs(urlparse(parallels_url('קצר')).query)['text'] == ['קצר']
    assert parallels_url(None) == '/parallels?text='


# The pages that send a reader's text to Parallels Search, and what they call.
SENDERS = {
    'web/pages/browse.py': 'search_for_parallels',
    'web/pages/search_results.py': '_find_parallels',
    'web/pages/search_input_notice.py': '_parallels_link',
}


def _function(path, name):
    tree = ast.parse((ROOT / path).read_text(encoding='utf-8'))
    found = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
             and n.name == name]
    assert len(found) == 1, (path, name, len(found))
    return found[0]


def _calls(node):
    return {(c.func.id if isinstance(c.func, ast.Name) else getattr(c.func, 'attr', None))
            for c in ast.walk(node) if isinstance(c, ast.Call)}


@pytest.mark.parametrize('path', sorted(SENDERS))
def test_each_sender_hands_its_text_over_in_storage(path):
    """A sender that went back to ui.navigate.to(parallels_url(...)) would bring the 414 back for
    every long page (the search notice keeps parallels_url for its link's address only)."""
    calls = _calls(_function(path, SENDERS[path]))
    assert 'open_parallels' in calls, (path, sorted(c for c in calls if c))
    assert 'demo_url' not in calls


def test_parallels_url_is_called_only_where_a_short_address_is_meant():
    users = sorted(p.relative_to(ROOT).as_posix() for p in (ROOT / 'web').rglob('*.py')
                   if 'parallels_url(' in p.read_text(encoding='utf-8'))
    assert users == ['web/pages/search_input_notice.py', 'web/parallels_handoff.py'], users
