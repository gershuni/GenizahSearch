# -*- coding: utf-8 -*-
"""What's New since a reader's version, the website's side (web/whats_new.py), with no page drawn.

* **Who sees the sign**: a first visit does not; a returning reader does, on three different days;
  opening the news, taking the tour or closing the line ends it.
* **What the server remembers and what the browser does**: the earlier menu's key is read once; a
  reader the server forgot gets their news from the browser's copy; a preview keeps nothing and is
  only for a developer's own machine.
* **Only what this server serves is news**: each gate is the predicate of the thing itself.
* **Addresses**: a tour's, a card's, and what an unknown one means.
* **Every stop's control is in the code**, and a tour page leaves no trace of itself.

The pages themselves: tests/render_smoke/test_whats_new_render.py; the tour's script in a real
browser: tests/test_whats_new_tour_browser.py.
"""
from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from shared import whats_new_stops, whats_new_tour as rules
from shared.whats_new_tour import NEXT_WEB, Stop
from web import safe_storage, whats_new
from web.components import whats_new_tour as tour_head

REPO = Path(__file__).resolve().parents[1]
TODAY = date(2027, 1, 10)


def _stop(key, version, needs='', area='search', show='/search?mode=exact', **more):
    return Stop(key, version, area, show, (f'{key} title', f'כותרת {key}'), (f'{key} text', f'טקסט {key}'),
                needs=needs, **more)


STOPS = (_stop('one', '12.7.0'), _stop('two', '12.7.0', area='browse', show='/browse?sys_id=1'),
         _stop('three', '12.7.0', area='browse', show='/browse?sys_id=1'), _stop('gated', '12.4.0', needs='passage'),
         _stop('old', '12.0.0'), _stop('coming', NEXT_WEB))


@pytest.fixture
def site(monkeypatch):
    """The website at 12.7.0 with STOPS, one visitor's storage, and a clock."""
    world = SimpleNamespace(storage={}, today=TODAY, writes=0, ready={'passage'}, scope={}, signed_in=False)

    def write(key, value):
        world.writes += 1
        world.storage[key] = value
        return True

    class Clock(date):
        @classmethod
        def today(cls):
            return world.today

    monkeypatch.delenv(rules.PREVIEW_ENV, raising=False)
    monkeypatch.setattr(whats_new, 'current_version', lambda: '12.7.0')
    monkeypatch.setattr(whats_new, 'BEFORE_STATES', '12.6.0')
    monkeypatch.setattr(whats_new.GlobalAuthState, 'is_logged_in', classmethod(lambda cls: world.signed_in))
    monkeypatch.setattr(whats_new_stops, 'WEB', STOPS)
    monkeypatch.setattr(whats_new, 'ready', lambda gate: gate in world.ready)
    monkeypatch.setattr(whats_new, 'safe_user_get', lambda key, default=None: world.storage.get(key, default))
    monkeypatch.setattr(whats_new, 'safe_user_set', write)
    monkeypatch.setattr(whats_new, 'date', Clock)
    monkeypatch.setattr(whats_new, 'localized_href', lambda path: path)
    monkeypatch.setattr(whats_new, 'keep_on_page', lambda is_trace: world.scope.update(trace=is_trace))
    return world


def _copy(version, **more):
    """A browser's copy of the state of a reader who last saw *version*."""
    return {**rules.first_state(version).to_dict(), **more}


def _open(path='/', *, returning=True, kept=True, host='genizahsearch.com'):
    parts = urlsplit(path)
    request = SimpleNamespace(url=SimpleNamespace(hostname=host, path=parts.path),
                              query_params={k: v[0] for k, v in parse_qs(parts.query).items()})
    return whats_new.open_page(request, returning=returning, kept=kept)


def _shown(news):
    return news.sign.line, news.sign.dot, news.sign.button


ALL, DOT, BUTTON, NONE = (True, True, True), (False, True, True), (False, False, True), (False, False, False)


# --- who sees the sign -----------------------------------------------------------------

def test_a_first_visit_has_no_sign_and_what_came_before_it_is_never_news(site):
    assert _shown(_open(returning=False)) == NONE
    assert site.storage[whats_new.STATE_KEY]['seen'] == '12.7.0'
    assert _shown(_open()) == NONE


def test_a_returning_reader_has_the_line_the_dot_and_the_button(site):
    news = _open()
    assert _shown(news) == ALL
    assert [stop.key for stop in news.fresh] == ['one', 'two', 'three']      # 12.6.0 is what they saw


def test_the_line_shows_on_three_days_and_the_dot_stays_with_the_button(site):
    seen = []
    for day in range(5):
        site.today = TODAY + timedelta(days=2 * day)
        news = _open()
        seen.append(_shown(news))
        if news.sign.line:
            news.line_shown()
    assert seen == [ALL, ALL, ALL, DOT, DOT]
    site.today = TODAY + timedelta(days=rules.OFFER_DAYS)
    assert _shown(_open()) == NONE


def test_a_page_view_writes_only_what_changed(site):
    _open().line_shown()
    assert site.writes == 2                     # the offer, and its first day
    for _ in range(4):
        _open().line_shown()
    assert site.writes == 2
    _open('/search')
    assert site.writes == 2


def test_closing_the_line_ends_the_line_and_the_dot_everywhere(site):
    news = _open()
    news.acknowledge()
    news.read_sign()
    assert _shown(news) == BUTTON
    assert _shown(_open('/search')) == BUTTON


@pytest.mark.parametrize('path', ['/whats-new', '/whats-new?since=9.0.0', '/search?mode=exact&tour=one&since=12.6.0',
                                  '/search?mode=exact&tour=one'])
def test_opening_the_news_or_a_tour_page_ends_both(site, path):
    news = _open(path)
    assert news.since == '12.6.0' and news.fresh       # what to show was read before it was acknowledged
    assert _shown(_open()) == BUTTON
    assert _open().since == '12.6.0'                   # "since your version" still answers


def test_a_page_open_in_another_tab_does_not_bring_the_news_back(site):
    early = _open()
    _open('/whats-new')
    early.line_shown()                                 # the first tab counts its day afterwards
    assert _shown(_open()) == BUTTON


def test_no_sign_and_no_write_when_the_session_could_not_be_minted(site):
    news = _open(returning=False, kept=False)
    news.line_shown()
    news.acknowledge()
    assert _shown(news) == NONE and site.writes == 0
    assert not news.restore(_copy('12.0.0'))


# --- what is remembered ------------------------------------------------------------------

@pytest.mark.parametrize('old, seen', [
    ('11.6.0-very-short-no-editions+ai-chatgpt+12.0.0+12.4.0', '12.4.0'),
    ('9.6.0', '9.6.0'),
    ('nonsense', '12.6.0'),
    (None, '12.6.0'),
    ({'a': 1}, '12.6.0'),
])
def test_the_earlier_menus_key_says_what_was_seen(site, old, seen):
    if old is not None:
        site.storage[whats_new.OLD_KEY] = old
    assert _open().reader.seen == seen


def test_a_reader_the_server_forgot_gets_their_news_from_the_browsers_copy(site):
    news = _open(returning=False)
    assert news.looks_new and _shown(news) == NONE
    assert news.restore(_copy('12.1.0')) is True
    assert _shown(news) == ALL and news.since == '12.1.0'
    assert _shown(_open()) == ALL                      # and the server knows them again
    assert not _open().looks_new


def test_the_three_days_are_counted_across_lapsed_sessions(site):
    """A reader whose session is lost before every visit: three days of the line, as for one whose
    session lives."""
    news = _open()
    shown = []
    for _visit in range(7):
        shown.append(news.sign.line)
        if news.sign.line:
            news.line_shown()
        copy = json.loads(json.dumps(news.state.to_dict()))
        site.storage.clear()
        site.today += timedelta(days=4)
        news = _open(returning=False)
        news.restore(copy)
    assert shown == [True] * 3 + [False] * 4


def test_the_copy_is_taken_without_what_this_site_does_not_know(site):
    def kept(**changes):
        state = whats_new.state_kept({**_copy('12.4.0'), **changes}, '12.7.0', {'one', 'gated'})
        return state and state.to_dict()

    assert kept() == _copy('12.4.0')
    offer = {'offered': '12.7.0', 'offered_on': '2027-01-01', 'days': 2, 'last_day': '2027-01-05'}
    none = {'offered': '', 'offered_on': '', 'days': 0, 'last_day': ''}
    assert kept(**offer) == {**_copy('12.4.0'), **offer}
    assert kept(missed=['gated', 'gone', '<b>'])['missed'] == ['gated']
    assert kept(since='13.0.0')['since'] == '12.4.0'
    assert kept(seen='13.0.0') is None                 # this server is older than what they saw
    for wrong in ({'offered': '13.0.0'}, {'offered': '+one+gone'}, {'offered': 'x' * 999}, {'offered_on': 'soon'},
                  {'last_day': '</script>'}):
        found = kept(**{**offer, **wrong})
        assert {name: found[name] for name in none} == none, wrong
    assert kept(**{**offer, 'offered': '+gated+one'})['offered'] == '+gated+one'


def test_the_copys_script_cannot_be_ended_by_what_it_holds():
    state = replace(rules.first_state('12.7.0'), offered='</script><b>')
    for script in (whats_new.keep_copy_js(state), whats_new.ask_copy_js(state, 'asked')):
        assert '<' not in script.replace('<=', '')


@pytest.mark.parametrize('kept', [None, '', '12.7.0', 'x', '<script>', {'a': 1}, ['12.1.0'], '99.0.0',
                                  {'seen': '99.0.0', 'since': '12.0.0'}, {'seen': 'x', 'since': 'y'}])
def test_a_copy_that_says_nothing_changes_nothing(site, kept):
    news = _open(returning=False)
    assert news.restore(kept) is False and _shown(news) == NONE


def test_the_copy_does_not_undo_what_another_tab_did(site):
    news = _open(returning=False)
    site.storage[whats_new.STATE_KEY] = rules.returning_state(['12.4.0'], '12.7.0', '12.6.0').to_dict()
    assert news.restore(_copy('9.0.0')) is False
    assert site.storage[whats_new.STATE_KEY]['seen'] == '12.4.0'


# --- a preview ----------------------------------------------------------------------------

@pytest.mark.parametrize('host, previewed', [('localhost', True), ('127.0.0.1', True), ('genizahsearch.com', False),
                                             ('localhost.example.org', False), (None, False)])
def test_a_preview_is_for_the_developers_own_machine(site, monkeypatch, host, previewed):
    monkeypatch.setenv(rules.PREVIEW_ENV, '13.0.0')
    news = _open(host=host)
    assert news.preview is previewed
    assert ('coming' in [stop.key for stop in news.shown]) is previewed


def test_a_preview_reads_and_writes_no_state(site, monkeypatch):
    monkeypatch.setenv(rules.PREVIEW_ENV, '13.0.0')
    site.storage[whats_new.STATE_KEY] = rules.first_state('9.0.0').to_dict()
    before = json.dumps(site.storage)
    for path in ('/', '/whats-new', '/?tour=coming'):
        news = _open(path, host='localhost')
        news.line_shown()
        news.acknowledge()
        news.restore(_copy('9.0.0'))
    assert json.dumps(site.storage) == before and site.writes == 0
    assert [stop.key for stop in _open(host='localhost').fresh] == ['coming']     # counted from 12.7.0


# --- what this server serves ----------------------------------------------------------------

def test_news_whose_data_is_missing_is_not_shown_and_is_news_when_it_comes(site):
    site.ready.clear()
    site.storage[whats_new.OLD_KEY] = '12.0.0'
    news = _open('/whats-new')
    assert 'gated' not in [stop.key for stop in news.shown]
    assert _open('/?tour=gated').tour is None
    site.ready.add('passage')
    site.today = TODAY + timedelta(days=rules.OFFER_DAYS)
    news = _open()
    assert [stop.key for stop in news.fresh] == ['gated'] and news.sign.dot
    assert news.tour_href().endswith('&since=12.0.0')    # the tour that visits it


def test_no_tour_is_offered_that_would_not_visit_what_the_line_names(site, monkeypatch):
    many = tuple(_stop(f'new{n}', '12.7.0') for n in range(rules.TOUR_STOPS))
    monkeypatch.setattr(whats_new_stops, 'WEB', many + (_stop('gated', '12.4.0', needs='passage'),))
    site.storage[whats_new.STATE_KEY] = replace(rules.first_state('12.7.0'), since='12.0.0', missed=('gated',)).to_dict()
    news = _open()
    assert [stop.key for stop in news.fresh] == ['gated'] and news.sign.line and news.tour_href() == ''


def _line(news, lang='he'):
    from web.components.whats_new_sign import _line_text
    return re.sub('</?bdi>', '', _line_text(news, lang))


def test_the_line_names_the_first_stops_by_their_titles(site, monkeypatch):
    monkeypatch.setattr('web.components.whats_new_sign.tr', whats_new_stops_translation)
    assert _line(_open()) == 'חדש באתר: כותרת one, כותרת two ועוד אחד.'


def test_the_line_says_a_release_in_its_own_words(site, monkeypatch):
    monkeypatch.setattr('web.components.whats_new_sign.tr', whats_new_stops_translation)
    said = {'two': ('the second', 'השני'), 'three': ('the third', 'השלישי')}
    named = tuple(replace(stop, line=said.get(stop.key)) for stop in STOPS)
    monkeypatch.setattr(whats_new_stops, 'WEB', named)
    news = _open()
    assert _line(news) == 'חדש באתר: השני, השלישי ועוד.' and news.tour_href()
    # nothing more than what it names; one stop alone; a newer release that says nothing of its own
    for keep, line in (({'two', 'three'}, 'חדש באתר: השני, השלישי.'), ({'two'}, 'חדש באתר: כותרת two.')):
        monkeypatch.setattr(whats_new_stops, 'WEB', tuple(stop for stop in named if stop.key in keep))
        assert _line(_open()) == line
    monkeypatch.setattr(whats_new_stops, 'WEB', (_stop('newer', '12.8.0'), _stop('newest', '12.8.0'), *named))
    monkeypatch.setattr(whats_new, 'current_version', lambda: '12.8.0')
    assert _line(_open()) == 'חדש באתר: כותרת newer, כותרת newest ועוד 3.'


def test_the_coming_releases_line_names_what_its_tour_shows():
    news = rules.stops('web', '12.7.0', '13.0.0')
    fresh = rules.newer_than(news, '12.7.0')
    named = rules.line_stops(fresh, whats_new.NAMED)
    assert [stop.key for stop in named] == ['improved-transcriptions', 'word-places', 'measure']
    assert set(named) <= set(fresh[:rules.TOUR_STOPS])


def test_every_gate_the_stops_use_is_answered_here():
    assert {stop.needs for stop in whats_new_stops.WEB} - {''} <= set(whats_new.GATES)
    versions = [release['version'] for release in rules.releases('web')]
    assert rules.problems('web', whats_new_stops.WEB, versions, whats_new.GATES) == []


@pytest.mark.parametrize('gate, target, served', [
    ('passage', 'web.passage_assets.passage_available', True),
    ('shelf', 'web.shelfmark_tree_assets.shelf_tree_available', True),
    ('catalogue', 'web.catalog_assets.catalog_available', True),
    ('discovery', 'web.discovery_assets.discovery_available', True),
])
def test_a_gate_is_the_things_own_predicate(monkeypatch, gate, target, served):
    for answer in (served, not served):
        monkeypatch.setattr(target, lambda answer=answer: answer)
        assert whats_new.ready(gate) is answer


@pytest.mark.parametrize('scale, words, puzzle, told', [
    (True, True, True, (True, True)), (True, True, False, (True, False)),
    (True, False, True, (False, False)), (False, True, True, (False, False)),
])
def test_measuring_is_announced_with_all_its_stops_tell_of(monkeypatch, scale, words, puzzle, told):
    """The lines of writing need their places, and the Puzzle its page."""
    monkeypatch.setattr('shared.image_scale.image_scale_enabled', lambda: scale)
    monkeypatch.setattr(whats_new, '_word_positions', lambda: words)
    monkeypatch.setattr('web.feature_flags.WEB_PUZZLE_ENABLED', puzzle)
    assert (whats_new.ready('image_scale'), whats_new.ready('puzzle_scale')) == told
    needs = {stop.key: stop.needs for stop in whats_new_stops.WEB}
    assert [needs[key] for key in ('measure', 'joins-measures', 'puzzle-true-size')] == ['image_scale', 'image_scale', 'puzzle_scale']


def test_what_only_editors_are_served_is_not_announced(monkeypatch):
    asked = []
    monkeypatch.setattr('web.editions_assets.translations_served_to', lambda editor: bool(asked.append(editor)) or editor)
    assert whats_new.ready('editions') is False and asked == [False]
    monkeypatch.setattr('web.keyboard_shortcuts.served_dictionaries', lambda editor=False: {'a': True, 'b': editor})
    assert whats_new.ready('dictionaries') is False


def test_an_ai_listing_is_news_while_it_is_live(monkeypatch):
    from web import ai_listings
    for name in (ai_listings.CHATGPT_SETTING, ai_listings.CLAUDE_SETTING):
        monkeypatch.delenv(name, raising=False)
    assert not whats_new.ready('ai_chatgpt') and not whats_new.ready('ai_claude')
    monkeypatch.setenv(ai_listings.CLAUDE_SETTING, 'https://claude.ai/directory/genizahsearch')
    assert not whats_new.ready('ai_chatgpt') and whats_new.ready('ai_claude')


# --- addresses ---------------------------------------------------------------------------------

def test_a_parameter_joins_an_address_that_has_a_query():
    assert whats_new.with_params('/browse?sys_id=1&q=a%20b', tour='x', since='12.4.0') == (
        '/browse?sys_id=1&q=a%20b&tour=x&since=12.4.0')
    assert whats_new.with_params('/lists', tour='x') == '/lists?tour=x'
    assert whats_new.with_params('/lists?tour=y#a', tour='x') == '/lists?tour=x#a'


def test_a_tour_address_is_a_stop_within_the_tour_of_that_range(site):
    tour = _open('/browse?sys_id=1&tour=two&since=12.6.0').tour
    assert [stop.key for stop in tour.stops] == ['one', 'two', 'three'] and tour.index == 1 and tour.more == 0
    alone = _open('/browse?sys_id=1&tour=two').tour
    assert [stop.key for stop in alone.stops] == ['two'] and alone.since is None
    # A stop the tour of that range does not visit is shown alone.
    assert _open('/search?tour=old&since=12.6.0').tour.stops[0].key == 'old'


def test_show_me_is_the_tour_of_all_that_is_new_from_its_stop(site, monkeypatch):
    """More than a tour's worth, as each has a card with a "Show me", which leads on to the others."""
    monkeypatch.setattr(whats_new.PageNews, 'tour_since', lambda *_: pytest.fail('a tour of the most important only'))
    monkeypatch.setattr(tour_head, 'localized_href', lambda path: path)
    monkeypatch.setattr(tour_head, 'tr', lambda text: text)
    href = whats_new.stop_href(STOPS[1], '11.0.0', whole=True)
    assert href == '/browse?sys_id=1&tour=two&since=11.0.0&tour_all=1'
    tour = _open(href).tour
    assert sorted(stop.key for stop in tour.stops) == ['gated', 'old', 'one', 'three', 'two']
    assert tour.stops[tour.index].key == 'two' and tour.more == 0
    data = tour_head.tour_data(_open(href))
    assert all(step['href'].endswith('&tour_all=1') for step in data['steps']) and data['steps'][0]['count'] == '1 of 5'


# --- the main item's examples ------------------------------------------------------------------

@pytest.fixture
def examples(site, monkeypatch):
    """The first stop is a release's main item, with a page, a search and the stop's own place."""
    looks = (rules.Look('own', ('Own', 'שלו'), ('', ''), sys_id='1'),
             rules.Look('page', ('A page', 'עמוד'), ('What is on it.', 'מה יש בו.'), sys_id='2', page=3, volume='IE7'),
             rules.Look('words', ('Search: abc', 'חיפוש: abc'), ('What it finds.', 'מה הוא מוצא.'), words='abc'))
    main = rules.MainItem(*[None] * 6, gains=(rules.Gain('one', ('{count} pages', '{count} עמודים'), ('T.', 'ט.'), looks),))
    monkeypatch.setattr(whats_new_stops, 'WEB', (replace(STOPS[1], main=main), *STOPS[2:]))
    monkeypatch.setattr(whats_new.whats_new_gains, 'COUNTS', {'one': lambda: 5})
    monkeypatch.setattr(tour_head, 'localized_href', lambda path: path)
    monkeypatch.setattr(tour_head, 'tr', lambda text: text)
    monkeypatch.setattr(tour_head, 'get_language', lambda: 'en')
    return looks


def test_the_tour_offers_the_examples_at_their_own_step_only(examples):
    data = tour_head.tour_data(_open('/browse?sys_id=1&tour=two&since=12.6.0'))
    step, later = data['steps']
    assert 'looks' not in later and step['text'] == 'two text' and 'ring' not in step
    assert [look['label'] for look in step['looks']] == ['Own', 'A page', 'Search: abc']
    assert [look['href'] for look in step['looks']] == [        # where the page is the stop's own, that one is open
        '', '/browse?sys_id=2&volume_ie=IE7&page=3&tour=two&tour_look=page&since=12.6.0',
        '/search?q=abc&mode=exact&tour=two&tour_look=words&since=12.6.0']
    assert 'looks' not in tour_head.tour_data(_open('/browse?sys_id=1&tour=three&since=12.6.0'))['steps'][0]


@pytest.mark.parametrize('key, said, ring', [('page', 'What is on it.', 'two'), ('words', 'What it finds.', 'new-results')])
def test_at_an_example_the_step_is_of_that_page(examples, key, said, ring):
    look = next(look for look in examples if look.key == key)
    href = whats_new.stop_href(STOPS[1], '12.6.0', whole=True, look=look)
    news = _open(href)
    assert news.tour.look is look and [stop.key for stop in news.tour.stops][news.tour.index] == 'two'
    data = tour_head.tour_data(news)
    step = data['steps'][data['index']]
    assert step['text'] == said and step['ring'] == ring and step['href'] == href and not step['missing']
    assert href.startswith(step['page']) and 'tour' not in step['page']      # so the next stop is on another page
    assert [bool(look['href']) for look in step['looks']] == [look.key != key for look in examples]


def test_an_example_that_is_not_there_is_the_stops_own_place(examples, monkeypatch):
    assert _open('/browse?sys_id=1&tour=two&tour_look=nothing').tour.look is None
    monkeypatch.setattr(whats_new.whats_new_gains, 'COUNTS', {'one': lambda: 0})        # its data was taken away
    tour = _open('/browse?sys_id=2&tour=two&tour_look=page').tour
    assert tour.look is None and tour.looks == ()


def test_a_tours_parameters_are_no_pages_own():
    """``all=1`` of the list by identification is its whole list, with no start page."""
    from web.pages.catalog_browse import _PAGE_PARAMS
    mine = (whats_new.TOUR_PARAM, whats_new.SINCE_PARAM, whats_new.ALL_PARAM, whats_new.LOOK_PARAM)
    assert set(mine) <= _PAGE_PARAMS and not {'all', 'page', 'q', 'sys_id'} & set(mine)
    # The script takes the same ones out of the address, and puts them back when the language is changed.
    script = tour_head._JS_PATH.read_text(encoding='utf-8')
    assert f'var PARAMS = {list(mine)};' in script


@pytest.mark.parametrize('query', ['tour=nothing', 'tour=', 'tour=coming', 'since=12.4.0', "tour='><script>&since=x"])
def test_an_unknown_tour_is_an_ordinary_page(site, query):
    news = _open(f'/search?{query}')
    assert news.tour is None and news.sign.dot and 'trace' not in site.scope
    assert tour_head.head_html(news) == ''


@pytest.mark.parametrize('raw, version', [('12.4.0', '12.4.0'), ('12.5.2', '12.5.2'), ('x', None), ('', None),
                                          (None, None), ('12.4', None), ('1.2.3.4', None)])
def test_a_since_that_is_not_a_version_is_none(raw, version):
    assert whats_new.version_asked(raw) == version


def test_a_version_with_no_entry_is_the_listed_one_below_it():
    from web.pages.whats_new import listed_version
    versions = [release['version'] for release in rules.releases()]
    assert '12.5.2' not in versions and listed_version(versions, '12.5.2') == '12.5.1'
    assert listed_version(versions, '12.4.0') == '12.4.0'
    assert listed_version(versions, '99.0.0') == versions[0]
    assert listed_version(versions, '1.0.0') == versions[-1]


# --- the tour's head ------------------------------------------------------------------------------

def _data(head: str) -> dict:
    return json.loads(re.search(r'<script type="application/json" id="gs-tour-data">(.*?)</script>', head, re.S)[1])


def test_the_steps_are_json_that_cannot_end_its_script(site, monkeypatch):
    nasty = replace(STOPS[0], title=('</script><img src=x onerror=alert(1)>&', 'א'))
    monkeypatch.setattr(whats_new_stops, 'WEB', (nasty,) + STOPS[1:])
    monkeypatch.setattr(tour_head, 'get_language', lambda: 'en')
    head = tour_head.head_html(_open('/search?tour=one'))
    assert '<img' not in head and head.count('</script>') == 3
    assert _data(head)['steps'][0]['title'] == nasty.title[0]


def test_the_steps_carry_the_whole_tour_in_the_pages_language(site, monkeypatch):
    monkeypatch.setattr(tour_head, 'get_language', lambda: 'he')
    monkeypatch.setattr(tour_head, 'localized_href', lambda path: path)
    monkeypatch.setattr('web.translations.get_language', lambda: 'he')
    monkeypatch.setattr(tour_head, 'tr', lambda text: whats_new_stops_translation(text))
    data = _data(tour_head.head_html(_open('/browse?sys_id=1&tour=three&since=12.6.0')))
    assert data['index'] == 2 and [step['key'] for step in data['steps']] == ['one', 'two', 'three']
    assert data['steps'][1]['href'] == '/browse?sys_id=1&tour=two&since=12.6.0'
    assert data['steps'][1]['page'] == data['steps'][2]['page']         # the next stop needs no loading
    tab = data['steps'][1]['tab']
    assert set(tab) == {'he', 'en'} and STOPS[1].title[0] in tab['en']['name'] and STOPS[1].title[1] in tab['he']['name']
    words = ' '.join([*data['words'].values(), data['more'],
                      *(step[name] for step in data['steps'] for name in ('title', 'text', 'count', 'name', 'missing', 'area'))])
    assert not re.search('[A-Za-z]{2,}', re.sub('one|two|three', '', words)), words


def whats_new_stops_translation(text):
    from shared.genizah_translations import TRANSLATIONS
    return TRANSLATIONS[text]


def test_every_word_of_the_news_has_its_hebrew():
    from shared.genizah_translations import TRANSLATIONS
    source = ''.join((REPO / path).read_text(encoding='utf-8') for path in (
        'web/components/whats_new_sign.py', 'web/components/whats_new_tour.py', 'web/pages/whats_new.py'))
    words = {eval(found) for found in re.findall(r"\btr\(((?:'[^']*'|\"[^\"]*\"))\)", source)}  # noqa: S307
    words |= set(tour_head.MISSING.values()) | {
        'New on the site: {a}.', 'New on the site: {a}, {b}.', 'New on the site: {a}, {b} and one more.',
        'New on the site: {a}, {b} and {n} more.', 'New on the site: {names}, and more.'} | {rules.area_label(area, 'web') for area in rules.AREAS}
    assert len(words) > 30
    assert [word for word in words if TRANSLATIONS.get(word, word) == word] == []


# --- each stop's control ------------------------------------------------------------------------------

def test_every_stops_control_is_marked_in_the_code():
    source = '\n'.join(path.read_text(encoding='utf-8') for path in (REPO / 'web').rglob('*.py'))
    marked = set(re.findall(r'data-tour=["\']?([a-z0-9-]+)', source))
    if 'data-tour=ai-{' in source:                       # one mark for the two listings' links
        marked |= {'ai-chatgpt', 'ai-claude'}
    keys = {stop.key for stop in whats_new_stops.WEB}
    assert keys - marked == set(), 'a stop with no control'
    assert {key for key in marked if not key.endswith('-')} - keys == set(), 'a mark of a stop that is gone'


# --- no trace ---------------------------------------------------------------------------------------

@pytest.mark.parametrize('key, trace', [
    ('browse_position', True), ('search_history', True), ('search_last_run', True), ('parallels_source_text', True),
    ('joins_lab', True), ('composition_history', True),
    ('search_history_limit', False), ('search_density', False), ('language', False), ('theme', False),
    (whats_new.STATE_KEY, False), (safe_storage._SESSION_UUID_KEY, False), ('current_page', False),
    # What one page hands to the next must reach it.
    ('parallels_text_handoff', False), ('reading_desk_handoff', False), ('incoming_filters', False),
    # What waits for another tab, and the rows its export files are made of.
    ('puzzle_staging', True), ('joins_lab_pending', True), ('export_search_payload', True), ('export_parallels_payload', True),
])
def test_what_a_tour_page_keeps_to_itself(key, trace):
    assert whats_new.is_trace(key) is trace


def test_a_tour_page_neither_reads_nor_changes_what_the_reader_left(monkeypatch):
    from nicegui.storage import request_contextvar
    stored = {'browse_position': 'theirs', 'language': 'he'}
    monkeypatch.setattr(safe_storage, 'app', SimpleNamespace(storage=SimpleNamespace(user=stored)))
    token = request_contextvar.set(SimpleNamespace(scope={}))
    try:
        assert safe_storage.safe_user_get('browse_position') == 'theirs' and not safe_storage.page_leaves_no_trace()
        safe_storage.keep_on_page(whats_new.is_trace)
        assert safe_storage.page_leaves_no_trace()
        assert safe_storage.safe_user_get('browse_position') is None
        safe_storage.safe_user_set('browse_position', 'the tour')
        assert safe_storage.safe_user_get('browse_position') == 'the tour'
        safe_storage.safe_user_set('search_history', ['x'])
        safe_storage.safe_user_pop('search_history')
        safe_storage.safe_user_set('language', 'en')         # a setting is the reader's own act
        assert stored == {'browse_position': 'theirs', 'language': 'en'}
        # The reader closed the tour: the page is an ordinary one from here.
        safe_storage.end_keep_on_page()
        assert safe_storage.safe_user_get('browse_position') == 'theirs'
        safe_storage.safe_user_set('browse_position', 'their next')
        assert stored['browse_position'] == 'their next'
    finally:
        request_contextvar.reset(token)


@pytest.mark.parametrize('acts', [False, True])
def test_a_tours_search_is_exported_only_once_the_page_is_the_readers(monkeypatch, acts):
    """The export files are made by another request, from the last rows stored: another tab's, while the
    tour's page only shows its own example."""
    from nicegui.storage import request_contextvar

    from web import export_state

    stored = {'joins_lab_pending': 'waits for its sign-in'}
    monkeypatch.setattr(safe_storage, 'app', SimpleNamespace(storage=SimpleNamespace(user=stored)))

    def search(query):
        export_state.set_search_export([{'uid': query, 'sys_id': '990001112220205171'}], query, 'exact', 0, None)

    search('theirs')
    token = request_contextvar.set(SimpleNamespace(scope={}))
    try:
        safe_storage.keep_on_page(whats_new.is_trace)
        search('the example')
        assert safe_storage.safe_user_pop('joins_lab_pending') is None
        if acts:
            whats_new.give_back()
    finally:
        request_contextvar.reset(token)
    assert export_state.get_search_export()['query'] == ('the example' if acts else 'theirs')
    assert stored['joins_lab_pending'] == 'waits for its sign-in'


# --- a signed-out reader --------------------------------------------------------------------

def test_a_signed_out_readers_tour_leaves_out_what_only_an_account_shows(site, monkeypatch):
    lists = _stop('lists', '12.7.0', area='lists', show='/lists', state='account')
    monkeypatch.setattr(whats_new_stops, 'WEB', (lists, *STOPS))
    out = _open()
    assert [stop.key for stop in out.fresh] == ['one', 'two', 'three', 'lists']       # named last
    assert 'lists' not in [stop.key for stop in out.tour_since('12.6.0')[0]] and out.tour_since('12.6.0')[1] == 0
    assert _open('/search?mode=exact&tour=one&since=12.6.0').tour.more == 0
    assert _open('/lists?tour=lists').tour.stops == (lists,)                          # its own "Show me" stays
    site.signed_in = True
    site.storage.clear()
    signed = _open()
    assert signed.fresh[0] == lists and lists in signed.tour_since('12.6.0')[0]


@pytest.mark.parametrize('tour, acts, loads', [
    (True, True, [True, False]),        # the page's own load, though the reader acted before it began
    (True, False, [True, True]),
    (False, False, [False, False]),
])
def test_only_what_a_tours_page_opens_by_itself_is_the_tours(tour, acts, loads):
    from nicegui.storage import request_contextvar

    token = request_contextvar.set(SimpleNamespace(scope={}))
    try:
        if tour:
            safe_storage.keep_on_page(whats_new.is_trace)
        is_tours_load = safe_storage.opened_by_tour()
        if acts:
            safe_storage.end_keep_on_page()
        assert [is_tours_load(), is_tours_load()] == loads
    finally:
        request_contextvar.reset(token)
