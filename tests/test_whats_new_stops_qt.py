# -*- coding: utf-8 -*-
"""Every desktop stop of the What's New tour, in the real main window: its control is there, on the
tab it names, called as the sentence calls it, in both languages and with the menu in tabs and at
the side; the tour ends where it began; and Esc is the strip's only from inside the strip.

The window is built in a process of its own (tests/whats_new_window_probe.py).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

import pytest

from desktop.show_me import NOT_IN_SIGHT, NOT_NOW, NOT_OFFERED, OPEN_FIRST, WAITS, WAY_THERE
from desktop.tour_examples import LIST, MANUSCRIPT, OF_CONTROL, WORDS
from desktop.whats_new_tour import EXAMPLE_COMES
from shared.genizah_translations import TRANSLATIONS
from shared.whats_new_stops import DESKTOP

pytestmark = pytest.mark.gui

HERE = Path(__file__).resolve().parent
WINDOWS = [(lang, menu) for lang in ('en', 'he') for menu in ('tabs', 'side')]

#: The words of the window that a stop's sentence uses.
NAMES = {
    'browse-all-pages': ['All pages'],
    'reading-desk': ['Reading Desk', 'All pages'],
    'texts-to-search': ['Transcriptions'],
    'manuscript-features': ['Focus Search'],
    'filter-texts': ['Filter texts'],
    'witnesses': ['Letter-level search', 'Witnesses'],
    'letter-level': ['Search method', 'Letter-level search'],
    'word-places': ['Words on image'],
    'puzzle-true-size': ['Fragment Puzzle'],
    'new-results': ['Matched in'],
}
#: What this window, with no manuscript, no results and no data, does not show.
NOT_HERE = {'browse-all-pages': 'page', 'reading-desk': 'page', 'word-places': 'page',
            'reading-differences': 'page',
            'measure': 'page', 'gap': 'page', 'identification-list': 'list', 'visual-similarity': 'page', 'improved-transcriptions': 'page', 'new-results': 'results',
            'witnesses': '', 'shelf-picker': ''}


def _probe(window):
    env = {**os.environ, 'QT_QPA_PLATFORM': 'offscreen', 'PYTHONIOENCODING': 'utf-8'}
    done = subprocess.run([sys.executable, str(HERE / 'whats_new_window_probe.py'), *window],
                          capture_output=True, text=True, encoding='utf-8', errors='replace', env=env,
                          timeout=240)
    line = next((line for line in done.stdout.splitlines() if line.startswith('PROBE ')), None)
    assert line, done.stdout[-3000:] + done.stderr[-6000:]
    return _without_examples(json.loads(line[len('PROBE '):]))


def _without_examples(seen):
    """What the probe *seen*, each stop's sentences without the line of examples under them."""
    if isinstance(seen, dict):
        return {key: _without_examples(value) for key, value in seen.items()}
    if isinstance(seen, list):
        return [_without_examples(value) for value in seen]
    heads = tuple('<br>' + _tr('Examples:', lang) for lang in ('en', 'he'))
    return min((seen.split(head)[0] for head in heads), key=len) if isinstance(seen, str) else seen


@lru_cache(maxsize=1)
def _all():
    with ThreadPoolExecutor(2) as pool:
        return dict(zip(WINDOWS, pool.map(_probe, WINDOWS)))


@pytest.fixture(params=WINDOWS, ids='-'.join)
def window(request):
    return request.param, _all()[request.param]


def _tr(text, lang):
    return TRANSLATIONS.get(text, text) if lang == 'he' else text


def test_every_stop_has_its_control_on_its_tab(window):
    _which, seen = window
    assert list(seen['stops']) == [stop.key for stop in DESKTOP]
    for key, stop in seen['stops'].items():
        assert stop['there'] and stop['right_tab'], key
        assert stop['focus_in_strip'], key


def test_every_control_in_sight_is_ringed_and_the_others_say_why(window):
    (lang, _menu), seen = window
    for key, stop in seen['stops'].items():
        hints = [_tr(text, lang) for text in (NOT_IN_SIGHT, NOT_NOW, *OPEN_FIRST.values())]
        if key in NOT_HERE:
            said = OPEN_FIRST.get(NOT_HERE[key], NOT_IN_SIGHT)
            assert stop['said'].endswith(_tr(said, lang)), (key, stop['said'])
            assert stop['way_there'] == WAY_THERE.get(NOT_HERE[key], ''), key
            assert stop['ringed'] == bool(stop['way_there']), key
        else:
            assert stop['ringed'] and stop['around'], key
            assert not stop['said'].endswith(tuple(hints)), key


def test_the_sentences_call_things_as_the_window_does(window):
    (lang, _menu), seen = window
    for stop in DESKTOP:
        for name in NAMES.get(stop.key, ()):
            shown = _tr(name, lang)
            assert any(text.strip().startswith(shown) for text in seen['texts']), (stop.key, shown)
            assert shown in stop.text[lang == 'he'], (stop.key, shown)


def test_the_tour_ends_where_it_began(window):
    _which, seen = window
    assert seen['ended'] and seen['back'] and seen['own_tab_bar']
    assert seen['closed_on_its_tab']            # the program closed in the middle of one


@pytest.mark.parametrize('state', ['results', 'page', 'list'])
def test_once_the_user_does_it_the_ring_moves_to_the_control(window, state):
    (lang, _menu), seen = window
    done = seen['done'][state]
    assert done['told'].endswith(_tr(OPEN_FIRST[state], lang))
    assert done['kept_focus'] and done['strip']
    assert set(done['stops']) == {stop.key for stop in DESKTOP if stop.state == state}
    for key, stop in done['stops'].items():
        assert stop['ringed'], (key, stop['said'])
        assert not stop['said'].endswith(tuple(_tr(said, lang) for said in (*OPEN_FIRST.values(), NOT_NOW, NOT_IN_SIGHT))), key


def test_the_tour_opens_a_manuscript_of_its_own(window):
    """Once the program has loaded, where none is open or the one that is lacks the control: that one comes back."""
    (lang, _menu), seen = window
    seen, theirs = seen['examples'], '990000000000000001'
    assert seen['loading'][0].endswith(_tr(EXAMPLE_COMES, lang)) and seen['loading'][1] is None
    ringed, said, opened, recent = seen['loaded']
    assert ringed and opened == MANUSCRIPT and recent == []
    assert not said.endswith(tuple(_tr(text, lang) for text in (EXAMPLE_COMES, *OPEN_FIRST.values())))
    assert seen['stays'] == MANUSCRIPT
    assert (seen['kept'], seen['replaced']) == (theirs, MANUSCRIPT)
    assert seen['put_back'] == [theirs, 2, True, [theirs]]
    assert seen['other_volume'] == [MANUSCRIPT, None, theirs, 'IE22']
    # After "Show me" its example stays, and the tour after it gives back what was open then.
    assert seen['after_show_me'] == [MANUSCRIPT, '990000000000000002']
    assert seen['edited'] == theirs
    # A hole to try "What fits in a gap" on, for that stop only; and what was open before the tour is back after it.
    hole = OF_CONTROL['btn_b_gap']
    assert seen['walk'] == [MANUSCRIPT, hole, MANUSCRIPT, theirs, 2]
    assert seen['gap'] == [hole, theirs]


def test_the_tour_runs_a_search_of_its_own_and_keeps_no_record_of_it(window):
    (lang, _menu), seen = window
    seen = seen['examples']
    ran, box, said = seen['typed']
    assert (ran, box) == ([], 'typed') and said.endswith(_tr(OPEN_FIRST['results'], lang))
    ran, said, counted = seen['searching']
    assert ran == [WORDS] and said.endswith(_tr(EXAMPLE_COMES, lang)) and counted
    ringed, said, in_strip, saved = seen['found']
    assert ringed and in_strip and saved == []
    assert not said.endswith(tuple(_tr(text, lang) for text in (EXAMPLE_COMES, *OPEN_FIRST.values())))
    assert seen['again'] == [WORDS]
    assert seen['modes'] == [0, 4]      # its own, and then the user's again


def test_an_example_that_is_pressed_opens_in_place_of_the_users_and_theirs_comes_back(window):
    """A page in its volume, whatever is open; a search, whatever is typed, once the one that runs has ended."""
    (lang, _menu), seen = window
    seen, theirs = seen['examples'], '990000000000000001'
    assert seen['example_page'] == ['990000000000000003', 2, 'IE33', True]
    ran, said = seen['example_waits']
    assert ran == [] and _tr(EXAMPLE_COMES, lang) in said and _tr(NOT_IN_SIGHT, lang) not in said
    assert seen['example_words'] == [['abc'], 'abc', 0]
    assert seen['example_found'] == [True, True, True]
    assert seen['example_next'] == [True, MANUSCRIPT]                   # the next stop's own
    assert seen['example_back'] == [theirs, None, 4, []]


def test_the_tour_searches_again_when_the_scholarly_transcriptions_are_ready(window):
    """What is new is not known without them, and their index is built again after an update of their data."""
    (lang, _menu), seen = window
    seen = seen['examples']
    ran, ringed, said = seen['not_ready']
    assert ran == [] and not ringed and said.endswith(_tr(NOT_OFFERED['preparing'], lang))
    tall, asked, line = seen['whole']                   # its second line is not cut off
    assert tall >= asked > line
    ran, said = seen['ready']
    assert ran == [WORDS] and said.endswith(_tr(EXAMPLE_COMES, lang))
    ringed, said = seen['with_them']
    assert ringed and not said.endswith(tuple(_tr(text, lang) for text in (EXAMPLE_COMES, NOT_IN_SIGHT, *WAITS)))
    assert seen['at_most'] <= 3


def test_the_tour_makes_a_list_of_its_own_and_puts_the_start_page_back(window):
    """In Browse by Identification: once its subjects have come, and never in place of the user's list."""
    (lang, _menu), seen = window
    seen = seen['examples']
    assert seen['no_catalogue'][0] == [] and seen['no_catalogue'][1].endswith(_tr(OPEN_FIRST['list'], lang))
    assert seen['subjects_come'][0] == [] and seen['subjects_come'][1].endswith(_tr(EXAMPLE_COMES, lang))
    ringed, said, listings, kept = seen['listed']
    assert ringed and listings == [LIST] and kept == []
    assert not said.endswith(tuple(_tr(text, lang) for text in (EXAMPLE_COMES, *OPEN_FIRST.values())))
    assert seen['start_again'] == [True, {}] and seen['list_kept'] == LIST
    assert seen['own_kept'] == [{'library': ['CUL']}] and seen['own_list'] == {'library': ['CUL']}


def test_the_notices_come_one_at_a_time_in_their_order(window):
    _which, seen = window
    assert seen['order'] == [['tour'], ['update'], ['news'], ['question'], ['tip']]


def test_an_open_reading_desk_is_not_told_to_open_a_manuscript(window):
    (lang, _menu), seen = window
    assert set(seen['desk']) == {stop.key for stop in DESKTOP if stop.state == 'page'}
    for key, (ringed, said) in seen['desk'].items():
        assert not ringed and said.endswith(_tr(NOT_IN_SIGHT, lang)), (key, said)


def test_a_double_click_closes_one_notice_and_hits_nothing_else(window):
    _which, seen = window
    assert seen['double_click'] == {'closed': True, 'next_is_up': True, 'dialog': False}


def test_the_tour_changes_no_setting(window):
    """Not the marks of what the user has used or been shown either."""
    _which, seen = window
    assert seen['written'] == []


@pytest.mark.parametrize('tab, search', [('search', 'search'), ('parallels', 'parallels')])
def test_esc_ends_the_tour_from_the_strip_and_stops_a_search_from_elsewhere(window, tab, search):
    _which, seen = window
    assert seen['esc'][tab] == {'elsewhere': [[search], True], 'in_strip': [[], False]}
