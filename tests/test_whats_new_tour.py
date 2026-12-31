# -*- coding: utf-8 -*-
"""What's New as places to see (shared/whats_new_tour.py) and its stops (shared/whats_new_stops.py):
which stops a version, a readiness check and a tour hold, when the sign shows and when it stops."""
from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import date, timedelta

import pytest

from shared import whats_new_stops, whats_new_tour as tour
from shared.genizah_translations import TRANSLATIONS
from shared.tool_drawings import DRAWINGS
from shared.whats_new_history import releases, version_key
from version import APP_VERSION

#: The readiness checks each app answers.
GATES = {
    'web': {'passage', 'editions', 'shelf', 'catalogue', 'dictionaries', 'discovery', 'word_positions',
            'readings', 'image_scale', 'puzzle_scale', 'gap_tool', 'ai_chatgpt', 'ai_claude',
            'reading_differences'},
    'desktop': {'passage', 'shelf', 'catalogue', 'word_positions', 'readings', 'lookalikes', 'image_scale', 'gap_tool',
                'reading_differences'},
}
SOURCES = {'web': whats_new_stops.WEB, 'desktop': whats_new_stops.DESKTOP}
DAY = date(2027, 1, 10)
#: The most characters of a text that says more than where to press: what was added, or what its suggestions rest on.
LONGER = {'improved-transcriptions': 160, 'visual-similarity': 175}


def _stop(key, version, area='search', needs=''):
    return tour.Stop(key, version, area, '/x', ('T', 'כ'), ('Text.', 'טקסט.'), needs=needs)


def _state(seen='12.0.0', **more):
    return tour.ReaderState(seen=seen, since=more.pop('since', seen), **more)


# --- the stops --------------------------------------------------------------------

@pytest.mark.parametrize('app', ['web', 'desktop'])
def test_the_stops_are_sound(app):
    versions = [release['version'] for release in releases(app)]
    assert tour.problems(app, SOURCES[app], versions, GATES[app]) == []


@pytest.mark.parametrize('app', ['web', 'desktop'])
def test_the_texts_are_short(app):
    for stop in SOURCES[app]:
        for title in stop.title:
            assert len(title.split()) <= 7, (stop.key, title)
            if app == 'web':      # the home page's line names titles one after the other
                assert ',' not in title and '،' not in title, (stop.key, title)
        for text in (text.replace('{n}', '333,640') for text in stop.text):
            assert len(text) <= LONGER.get(stop.key, 135) and text.endswith('.'), (stop.key, len(text), text)
            assert '—' not in text, stop.key


def test_the_main_item_says_the_same_in_both_languages_and_apps():
    """One for a release at most: its figures, a line in both texts, and the small print, whole in both languages."""
    mains = {app: [stop for stop in SOURCES[app] if stop.main] for app in SOURCES}
    for app, found in mains.items():
        assert len({stop.version for stop in found}) == len(found), app
        for main in (stop.main for stop in found):
            sentences = [main.more, main.meaning, *(what for _figure, what in main.figures), *(text for _h, text in main.notes)]
            headings = [main.example, *(figure for figure, _what in main.figures), *(heading for heading, _t in main.notes)]
            assert all(text.rstrip('"').endswith('.') and '—' not in text for pair in sentences for text in pair)
            assert all(text and not text.endswith('.') for pair in headings for text in pair)
            for english, hebrew in sentences + headings:
                assert re.findall(r'\d[\d,.]*\d|\d', english) == re.findall(r'\d[\d,.]*\d|\d', hebrew), english
            before, after = (tour.marked(line) for _name, line in main.lines)
            assert [piece for piece, differs in before if not differs] == [piece for piece, differs in after if not differs]
            assert all(a != b for (a, differs), (b, _d) in zip(before, after) if differs)
    assert [stop.main for stop in mains['web']] == [stop.main for stop in mains['desktop']]


def test_the_two_apps_show_a_gap_on_one_page():
    from desktop.tour_examples import OF_CONTROL
    [web], [desktop] = ([stop for stop in SOURCES[app] if stop.key == 'gap'] for app in ('web', 'desktop'))
    assert web.show.endswith(OF_CONTROL[desktop.show.partition(':')[2]]) and web.text == desktop.text


def test_a_main_item_stands_over_the_others():
    first, second = _stop('a', '12.0.0'), replace(_stop('b', '12.0.0'), main=object())
    assert tour.main_first([first, second]) == ([second], [first])
    assert tour.tour([first, second]) == [second, first]
    assert tour.marked('one [two] three') == [('one ', False), ('two', True), (' three', False)]


def test_each_area_has_its_drawing_and_its_hebrew_name():
    for name, area in tour.AREAS.items():
        assert area.icon in DRAWINGS, name
        for app in ('web', 'desktop'):
            assert tour.area_label(name, app) in TRANSLATIONS, (name, app)


def test_problems_names_what_is_wrong():
    bad = tour.Stop('Bad Key', '1.2.3', 'nowhere', 'x', ('T', ''), ('x', 'x'), needs='nope', state='asleep')
    assert len(tour.problems('web', [bad], ['12.0.0'], [])) == 7
    good = _stop('a', '12.0.0')
    assert tour.problems('web', [good, good], ['12.0.0'], []) == ['web a: listed twice']


def test_a_release_waits_for_its_number():
    """"{n}" may stand in a coming stop's text, never in a released one's."""
    coming = tour.Stop('a', tour.NEXT_WEB, 'search', '/x', ('T', 'כ'), ('It adds {n}.', 'נוספו {n}.'))
    assert tour.problems('web', [coming], ['12.0.0'], []) == []
    assert tour.problems('web', [replace(coming, version='12.0.0')], ['12.0.0'], []) == [
        'web a: released with a number not written in']


def test_the_coming_releases_stops_are_hidden_until_the_bump():
    source = [_stop('coming', tour.NEXT_WEB), _stop('there', '12.0.0')]
    assert [s.key for s in tour.stops('web', '12.7.0', source=source)] == ['there']
    shown = tour.stops('web', '12.7.0', preview='13.0.0', source=source)
    assert [(s.key, s.version) for s in shown] == [('coming', '13.0.0'), ('there', '12.0.0')]


def test_a_server_rolled_back_does_not_show_what_it_does_not_have():
    source = [_stop('new', '13.0.0'), _stop('old', '12.0.0')]
    assert [s.key for s in tour.stops('web', '12.7.0', source=source)] == ['old']


def test_newest_release_first_and_the_files_order_within_it():
    source = [_stop('old', '9.15.0'), _stop('a', '12.10.0'), _stop('b', '12.10.0'), _stop('c', '12.9.0')]
    assert [s.key for s in tour.stops('web', '12.10.0', source=source)] == ['a', 'b', 'c', 'old']


def test_an_unknown_app_is_refused():
    with pytest.raises(ValueError):
        tour.stops('phone', APP_VERSION)


@pytest.mark.parametrize('raw, version', [('13.0.0', '13.0.0'), (' v13.0.0 ', '13.0.0'), ('', None), ('yes', None)])
def test_the_preview_takes_a_version(monkeypatch, raw, version):
    monkeypatch.setenv(tour.PREVIEW_ENV, raw)
    assert tour.preview_version() == version


def test_a_check_is_asked_once_and_a_broken_one_hides_its_stops():
    asked = []

    def ready(gate):
        asked.append(gate)
        if gate == 'broken':
            raise RuntimeError('no file')
        return gate == 'there'

    found = [_stop('a', '12.0.0', needs='there'), _stop('b', '12.0.0', needs='there'),
             _stop('c', '12.0.0', needs='broken'), _stop('d', '12.0.0')]
    shown, waiting = tour.by_readiness(found, ready)
    assert [s.key for s in shown] == ['a', 'b', 'd'] and [s.key for s in waiting] == ['c']
    assert asked == ['there', 'broken']


def test_a_step_of_the_version_always_changes_what_is_shown():
    versions = ['13.0.0', '12.7.0', '12.6.0', '12.3.0', '12.2.0', '12.0.0', '11.0.0']
    found = [_stop('a', '13.0.0'), _stop('b', '12.3.0'), _stop('c', '12.0.0')]
    assert tour.steps(found, versions, '12.7.0') == ('12.2.0', '')          # 12.6.0 and 12.3.0 show the same
    assert tour.steps(found, versions, '12.6.0', '12.6.0') == ('12.2.0', '')
    assert tour.steps(found, versions, '12.2.0') == ('11.0.0', '12.7.0')
    assert tour.steps(found, versions, '12.2.0', '12.6.0') == ('11.0.0', '12.6.0')  # back to the reader's own
    assert tour.steps(found, versions, '11.0.0') == ('', '12.2.0')
    assert tour.steps(found, versions, '13.0.0', '13.0.0') == ('12.7.0', '')        # nothing new, and before it
    assert tour.steps([], versions, '12.7.0') == ('', '')


def test_a_tour_is_short_and_goes_area_by_area():
    source = [_stop(f'{area}-{n}', '13.0.0', area) for n in range(3) for area in ('browse', 'search', 'lists')]
    source += [_stop('older', '12.0.0', 'search')]
    chosen = tour.tour(tour.stops('web', '13.0.0', source=source))
    assert len(chosen) == tour.TOUR_STOPS and 'older' not in [s.key for s in chosen]
    areas = [s.area for s in chosen]
    assert areas == sorted(areas, key=list(tour.AREAS).index)
    assert [s.key for s in chosen if s.area == 'search'] == ['search-0', 'search-1', 'search-2']


def test_the_cards_are_grouped_by_area():
    found = [_stop('l', '12.0.0', 'lists'), _stop('s', '12.0.0', 'search')]
    assert [(area, [s.key for s in inside]) for area, inside in tour.by_area(found)] == [
        ('search', ['s']), ('lists', ['l'])]


def test_long_dates():
    assert tour.long_date('2026-12-13', 'en') == '13 December 2026'
    assert tour.long_date('2026-12-13', 'he') == '13 בדצמבר 2026'


# --- the reader's state -----------------------------------------------------------

def test_a_state_survives_storage():
    state = _state(missed=('a',), offered='12.4.0', offered_on='2027-01-10', days=2, last_day='2027-01-11')
    assert tour.ReaderState.from_dict(json.loads(json.dumps(state.to_dict()))) == state


@pytest.mark.parametrize('raw', [None, 'x', {}, {'seen': '12.0.0'}, {'seen': 'x', 'since': '12.0.0'},
                                 {'seen': '12.0.0', 'since': '12.0.0', 'days': 'many'},
                                 {'seen': '12.0.0', 'since': '12.0.0', 'missed': 7}])
def test_a_state_that_cannot_be_read_is_none(raw):
    assert tour.ReaderState.from_dict(raw) is None


def test_a_new_reader_has_no_news():
    source = [_stop('a', '13.0.0'), _stop('b', '9.0.0')]
    state = tour.first_state('13.0.0')
    assert tour.fresh(state, source) == []
    assert tour.sign(tour.begin(state, [], DAY), [], DAY) == tour.Sign()


@pytest.mark.parametrize('remembered, seen', [
    (['11.6.0-very-short-no-editions+ai-chatgpt+12.0.0+12.1.0+12.4.0'], '12.4.0'),
    (['12.6.0', None, '12.7.0'], '12.7.0'),
    (['99.0.0', '9.15.0-friedman'], '9.15.0'),     # newer than the program: not its version
    (['8.5.2', '', None], '9.0.0'),                 # before the history starts: from its first
    ([], '12.0.0'),
])
def test_a_reader_from_before_the_states(remembered, seen):
    state = tour.returning_state(remembered, '12.7.0', otherwise='12.0.0')
    assert (state.seen, state.since) == (seen, seen)


def test_whats_new_starts_at_the_readers_version_and_stays_there_after_it_was_opened():
    source = [_stop('a', '13.0.0'), _stop('b', '12.4.0')]
    state = _state('12.6.0')
    assert tour.start_version(state, source) == '12.6.0'
    state = tour.acknowledge(state, '13.0.0', source)
    assert (state.seen, tour.start_version(state, source)) == ('13.0.0', '12.6.0')
    # a release with nothing to see, opened again: the page still shows the last news
    state = tour.acknowledge(state, '13.0.1', source)
    assert (state.seen, tour.start_version(state, source)) == ('13.0.1', '12.6.0')


def test_an_older_version_never_takes_back_what_was_seen():
    state = tour.acknowledge(_state('13.0.0', since='12.0.0'), '12.7.0', [_stop('b', '12.4.0')])
    assert (state.seen, state.since) == ('13.0.0', '12.0.0')


def test_whats_new_for_a_reader_it_knows_nothing_about_is_never_empty():
    shown = tour.stops('web', APP_VERSION)
    start = tour.version_before_news('web', shown)
    assert tour.newer_than(shown, start)
    assert version_key(start) < version_key(shown[0].version)
    assert tour.version_before_news('web', []) == releases('web')[0]['version']


# --- the sign ---------------------------------------------------------------------

def _shown(state, news, day):
    """One day of a reader who sees the page and does nothing: the sign, and the state after."""
    state = tour.begin(state, news, day)
    now = tour.sign(state, news, day)
    return now, tour.count_day(state, day) if now.line else state


def test_the_line_shows_on_three_different_days_and_the_button_leaves_after_thirty():
    news, state, lines = [_stop('a', '12.7.0')], _state(), []
    for offset in range(60):
        day = DAY + timedelta(days=offset)
        for _again in range(3):                     # three pages the same day count once
            now, state = _shown(state, news, day)
        lines.append(now.line)
        assert now.button == now.dot == (offset < tour.OFFER_DAYS)
    assert lines == [True] * tour.LINE_DAYS + [False] * (60 - tour.LINE_DAYS)


def test_opening_or_closing_ends_the_line_and_the_dot_and_leaves_the_button():
    news = [_stop('a', '12.7.0')]
    _now, state = _shown(_state(), news, DAY)
    state = tour.acknowledge(state, '12.7.0', news)
    assert tour.fresh(state, news) == []
    assert tour.sign(state, tour.fresh(state, news), DAY) == tour.Sign(button=True)
    assert tour.sign(state, [], DAY + timedelta(days=tour.OFFER_DAYS)) == tour.Sign()


def test_the_next_news_waits_for_thirty_days_and_adds_up():
    first, second, third = _stop('a', '12.7.0'), _stop('b', '12.8.0'), _stop('c', '12.9.0')
    _now, state = _shown(_state(), [first], DAY)
    state = tour.acknowledge(state, '12.7.0', [first])
    for offset in (7, 14, 29):
        news = tour.fresh(state, [third, second, first])
        now, state = _shown(state, news, DAY + timedelta(days=offset))
        assert not now.line and not now.dot
    now, state = _shown(state, tour.fresh(state, [third, second, first]), DAY + timedelta(days=30))
    assert now.line and now.dot
    assert [s.key for s in tour.fresh(state, [third, second, first])] == ['c', 'b']


def test_a_major_release_does_not_wait_and_does_not_start_twice():
    small, major, after = _stop('a', '12.9.0'), _stop('b', '13.0.0'), _stop('c', '13.0.1')
    _now, state = _shown(_state(), [small], DAY)
    state = tour.acknowledge(state, '12.9.0', [small])
    # met first at 13.0.1: the X.0.0 is still in the news
    now, state = _shown(state, tour.fresh(state, [after, major, small]), DAY + timedelta(days=5))
    assert now.line and state.days == 1
    later = _stop('d', '13.1.0')
    _now, state = _shown(state, tour.fresh(state, [later, after, major, small]), DAY + timedelta(days=6))
    assert state.offered == '13.0.1' and state.days == 2   # the same offer goes on, with more in it


def test_a_release_with_nothing_to_see_gives_no_sign():
    state = _state('12.7.0')
    now, state = _shown(state, tour.fresh(state, [_stop('a', '12.7.0')]), DAY)
    assert now == tour.Sign()


def test_data_that_comes_after_its_release_is_news_when_it_comes():
    ready, late, old = _stop('a', '13.0.0'), _stop('b', '13.0.0', needs='x'), _stop('o', '9.0.0', needs='x')
    state = tour.acknowledge(_state(), '13.0.0', [ready], waiting=[late, old])
    assert state.missed == ('b',)                    # an old one only blinked: not news
    assert tour.fresh(state, [ready]) == []
    news = tour.fresh(state, [ready, late, old])
    assert [s.key for s in news] == ['b']
    now, state = _shown(state, news, DAY)
    assert now.line and now.dot
    state = tour.acknowledge(state, '13.0.0', [ready, late, old])
    assert state.missed == () and tour.fresh(state, [ready, late, old]) == []
    assert state.since == '12.0.0'


def test_a_clock_set_back_does_not_hide_the_news_for_good():
    news = [_stop('a', '12.7.0')]
    state = _state(offered='12.6.0', offered_on='2031-01-01')
    now, _after = _shown(state, news, DAY)
    assert now.line
