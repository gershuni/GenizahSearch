# -*- coding: utf-8 -*-
"""The mark on a new control: which are marked and for how long (shared/new_controls.py), that every name
marked is on a control of its app, and what the website's page gets (web/new_controls.py)."""
from __future__ import annotations

import json
import re
from datetime import date, timedelta
from pathlib import Path

import pytest

from shared import new_controls as rules, whats_new_stops
from shared.whats_new_tour import NEXT_WEB, Stop
from web import new_controls, whats_new

REPO = Path(__file__).resolve().parents[1]
OUT = date(2027, 1, 10)
HISTORY = [{'version': '13.0.0', 'date': OUT.isoformat()}, {'version': '12.7.0', 'date': '2026-11-01'}]


def _stop(key, area='browse', version='13.0.0', mark=None):
    return Stop(key, version, area, '/x', ('T', 'כ'), ('Text.', 'טקסט.'), mark=(key,) if mark is None else mark)


@pytest.fixture(autouse=True)
def history(monkeypatch):
    monkeypatch.setattr(rules, 'HISTORY', HISTORY)


@pytest.mark.parametrize('days, new', [(0, True), (30, True), (31, False)])
def test_a_control_is_new_for_a_month_after_its_release(days, new):
    found = rules.still_new([_stop('a'), _stop('unmarked', mark=()), _stop('old', version='12.7.0')],
                            OUT + timedelta(days=days))
    assert [stop.key for stop in found] == (['a'] if new else [])


def test_a_release_with_no_date_yet_is_new():
    assert rules.still_new([_stop('a', version='13.1.0')], OUT)


def test_at_most_three_at_once_in_one_part_and_the_next_when_one_was_used():
    new = [_stop(key) for key in 'abcd'] + [_stop('p', area='puzzle', mark=('p', 'q'))]
    assert rules.to_mark(new, ()) == ['a', 'b', 'c', 'p', 'q']
    assert rules.to_mark(new, {'b', 'p'}) == ['a', 'c', 'd', 'q']


def test_every_marked_control_is_in_its_app():
    web = '\n'.join(path.read_text(encoding='utf-8') for path in (REPO / 'web').rglob('*.py'))
    on_the_page = {name for names in re.findall(r'data-(?:tour|new)=["\']?([a-z0-9-]+)', web) for name in names.split()}
    desktop = '\n'.join(path.read_text(encoding='utf-8')
                        for path in (REPO / 'genizah_app.py', *(REPO / 'desktop').rglob('*.py')))
    for stop in whats_new_stops.WEB:
        assert set(stop.mark) <= on_the_page, stop.key
    # Those the tour points at are looked for in the real window (tests/test_whats_new_stops_qt.py).
    pointed_at = {stop.show.split(':')[1] for stop in whats_new_stops.DESKTOP}
    for stop in whats_new_stops.DESKTOP:
        for name in set(stop.mark) - pointed_at:
            assert re.search(rf'(?:self|win|window|owner)\.{name}\b[^=\n]*=[^=]', desktop), (stop.key, name)


def test_the_page_gets_the_stops_the_limit_and_the_reset(monkeypatch):
    html = new_controls.head_html([_stop('a'), _stop('b', mark=())])
    assert json.dumps([['browse', ['a']]]) in html and f'>= {rules.MOST}' in html and '__' not in html
    assert new_controls.head_html([_stop('b', mark=())]) == ''
    main = (REPO / 'web' / 'main.py').read_text(encoding='utf-8')
    assert 'new_controls.head_html(news.shown)' in main and 'new_controls.DROP_JS' in main


def test_what_the_page_shows_is_marked_only_with_its_switch_on(monkeypatch):
    monkeypatch.setattr(whats_new, '_word_positions', lambda: True)
    for gate, switch in (('image_scale', 'IMAGE_SCALE_ENABLED'), ('gap_tool', 'GAP_TOOL_ENABLED')):
        for value in ('1', '0'):
            monkeypatch.setenv(switch, value)
            assert whats_new.ready(gate) is (value == '1')
    assert {'measure', 'gap'} <= {stop.key for stop in whats_new_stops.WEB if stop.version == NEXT_WEB or stop.needs}
