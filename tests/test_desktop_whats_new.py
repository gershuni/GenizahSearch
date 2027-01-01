# -*- coding: utf-8 -*-
"""What is new to a desktop user (desktop/whats_new.py): the version they come from, however it is
found, when the bar shows, and what is written to the settings. No window: the rules themselves
are tested in tests/test_whats_new_tour.py."""
from __future__ import annotations

import ast
import re
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from desktop import whats_new
from shared import whats_new_tour as rules
from shared.whats_new_history import releases
from version import APP_VERSION

ROOT = Path(__file__).resolve().parent.parent
WINDOW = SimpleNamespace(_catalog_offered=True)


@pytest.fixture
def cfg(monkeypatch):
    """The settings as a dict, and every write to them."""
    store, writes = {}, []

    def save(new):
        writes.append(new)
        store.update(new)
    monkeypatch.setattr(whats_new, '_read_app_config', lambda: (dict(store), None))
    monkeypatch.setattr(whats_new, 'save_app_config', save)
    monkeypatch.setattr(whats_new, 'is_ready', lambda _window, _gate: True)
    monkeypatch.delenv(rules.PREVIEW_ENV, raising=False)
    return SimpleNamespace(store=store, writes=writes)


@pytest.fixture
def day(monkeypatch):
    """Today, which the test moves."""
    now = SimpleNamespace(date=date(2027, 1, 10))
    monkeypatch.setattr(whats_new, 'date', SimpleNamespace(today=lambda: now.date))
    return now


def _after_an_update(monkeypatch, running='13.0.0'):
    """This copy is *running*, and its stops are those of the coming release and before."""
    coming = [rules.replace(stop, version=running) if stop.version == rules.NEXT_DESKTOP else stop
              for stop in rules.stops('desktop', APP_VERSION, running)]
    monkeypatch.setattr(whats_new, 'APP_VERSION', running)
    monkeypatch.setattr(whats_new, 'stops', lambda app, now, preview=None: rules.stops(app, now, preview, coming))


# -- the version the user comes from --------------------------------------------------------------

@pytest.mark.parametrize('kept, seen', [
    ({}, APP_VERSION),                                                   # a new installation
    ({'results_text_level': 2}, APP_VERSION),                            # the installer's settings alone
    ({'whats_new_seen': '11.5.0'}, '11.5.0'),
    ({'whats_new_seen': '9.13.0', 'telemetry_last_asked_version': '12.0.0'}, '12.0.0'),
    ({'tips_starts': 4, 'telemetry_consent_version': '11.0.0'}, '11.0.0'),
    ({'tips_starts': 4}, whats_new.OTHERWISE),
    ({'citation_reminder_seen': True}, whats_new.OTHERWISE),
    ({'telemetry_first_run_shown': True}, whats_new.OTHERWISE),
    ({'tips_starts': 4, 'last_dismissed_version': '12.7.0'}, whats_new.OTHERWISE),  # offered, not installed
    ({'last_dismissed_version': '12.0.0'}, APP_VERSION),
    ({'whats_new_seen': 'x'}, whats_new.OTHERWISE),
])
def test_the_version_is_found_and_kept(cfg, kept, seen):
    cfg.store.update(kept)
    assert whats_new.reader_state().seen == seen
    assert cfg.store[whats_new.STATE_KEY]['seen'] == seen
    cfg.store['telemetry_last_asked_version'] = APP_VERSION       # what a later step writes
    assert whats_new.reader_state().seen == seen
    assert len(cfg.writes) == 1


def test_settings_held_by_another_program_decide_nothing(cfg, day, monkeypatch):
    """One failed read must not make a returning user a new installation for good."""
    cfg.store['whats_new_seen'] = '12.0.0'
    _after_an_update(monkeypatch)
    news = whats_new.News(WINDOW)
    with monkeypatch.context() as held:
        held.setattr(whats_new, '_read_app_config', lambda: ({}, 'busy'))
        assert whats_new.reader_state() is None
        assert not news.for_the_bar() and news.since()
        news.bar_was_shown()
        news.acknowledge()
        assert cfg.writes == []
    assert news.for_the_bar() and news.state.seen == '12.0.0'


def test_damaged_settings_are_an_earlier_runs(cfg, monkeypatch):
    monkeypatch.setattr(whats_new, '_read_app_config', lambda: ({}, 'unreadable'))
    assert whats_new.reader_state().seen == whats_new.OTHERWISE


def test_a_state_that_cannot_be_read_is_found_again(cfg):
    cfg.store.update({whats_new.STATE_KEY: {'seen': '?'}, 'whats_new_seen': '11.5.0'})
    assert whats_new.reader_state().seen == '11.5.0'


def test_the_version_is_read_before_anything_at_startup_asks():
    """The first-run window is modal and may restart the program, and the usage question writes the
    running version over a setting this reads."""
    tree = ast.parse((ROOT / 'genizah_app.py').read_text(encoding='utf-8'))
    start = next(ast.unparse(node) for node in ast.walk(tree)
                 if isinstance(node, ast.FunctionDef) and node.name == 'on_startup_finished')
    read = start.index('whats_new.reader_state()')
    for later in ('offer_index_setup(self)', 'check_updates_auto()', 'notice_order.begin(self)',
                  '_maybe_show_first_run_prompt'):
        assert read < start.index(later), later


def test_the_old_setting_is_read_and_never_written():
    for path in [ROOT / 'genizah_app.py', *(ROOT / 'desktop').rglob('*.py')]:
        if "'whats_new_seen'" in path.read_text(encoding='utf-8'):
            assert path.name == 'whats_new.py', path


# -- the bar --------------------------------------------------------------------------------------

def test_the_bar_shows_on_three_days_and_stops(cfg, day, monkeypatch):
    cfg.store['whats_new_seen'] = '12.6.0'
    _after_an_update(monkeypatch)
    shown_on = []
    for _ in range(8):
        news = whats_new.News(WINDOW)               # a start of the program
        if news.for_the_bar():
            news.bar_was_shown()
            shown_on.append(day.date)
            assert whats_new.News(WINDOW).for_the_bar()     # again on the same day
        day.date += timedelta(days=1)
    assert len(shown_on) == rules.LINE_DAYS


def test_a_day_the_bar_was_not_shown_on_is_not_counted(cfg, day, monkeypatch):
    cfg.store['whats_new_seen'] = '12.6.0'
    _after_an_update(monkeypatch)
    for _ in range(10):
        assert whats_new.News(WINDOW).for_the_bar()
        day.date += timedelta(days=1)


def test_acknowledged_news_does_not_come_back(cfg, day, monkeypatch):
    cfg.store['whats_new_seen'] = '12.6.0'
    _after_an_update(monkeypatch)
    news = whats_new.News(WINDOW)
    assert news.for_the_bar() and news.since() == '12.6.0'
    news.acknowledge()
    assert not news.for_the_bar() and not whats_new.News(WINDOW).for_the_bar()
    assert news.since() == '12.6.0'                 # the window still counts from there


def test_a_downgrade_repeats_nothing(cfg, day, monkeypatch):
    cfg.store['whats_new_seen'] = '12.6.0'
    # Hold both versions fixed so the downgrade remains a downgrade after a release.
    _after_an_update(monkeypatch, running='13.0.0')
    whats_new.News(WINDOW).acknowledge()
    with monkeypatch.context() as older:
        _after_an_update(older, running='12.7.0')
        news = whats_new.News(WINDOW)
        assert not news.for_the_bar()
        news.acknowledge()
    assert cfg.store[whats_new.STATE_KEY]['seen'] == '13.0.0'
    assert not whats_new.News(WINDOW).for_the_bar()


def test_a_new_installation_has_no_bar(cfg, day, monkeypatch):
    _after_an_update(monkeypatch)
    news = whats_new.News(WINDOW)
    assert news.shown() and not news.fresh() and not news.for_the_bar()


def test_a_stop_whose_data_comes_later_is_news_then(cfg, day, monkeypatch):
    cfg.store['whats_new_seen'] = '10.0.0'
    monkeypatch.setattr(whats_new, 'is_ready', lambda _window, gate: gate != 'shelf')
    news = whats_new.News(WINDOW)
    assert 'shelf-picker' not in {stop.key for stop in news.fresh()}
    news.acknowledge()
    assert not news.fresh()
    monkeypatch.setattr(whats_new, 'is_ready', lambda _window, _gate: True)
    assert {stop.key for stop in whats_new.News(WINDOW).fresh()} == {'shelf-picker'}


def test_the_window_counts_from_a_release_it_lists(cfg):
    """A version with no news of its own, or one above this copy's, is not in the list."""
    listed = {release['version'] for release in releases('desktop')}
    assert '12.5.2' not in listed
    for seen, since in (('12.5.2', '12.0.0'), ('99.0.0', releases('desktop')[0]['version']), ('8.0.0', '9.0.0')):
        cfg.store[whats_new.STATE_KEY] = rules.ReaderState(seen=seen, since=seen).to_dict()
        assert whats_new.News(WINDOW).since() == since


# -- the preview ----------------------------------------------------------------------------------

def test_a_preview_neither_reads_nor_writes_the_settings(cfg, day, monkeypatch):
    """With stops of its own: after a release the file has none that wait for the next."""
    from shared import whats_new_stops
    preview = '99.0.0'
    here = [stop for stop in whats_new_stops.DESKTOP if not stop.needs][:2]
    monkeypatch.setattr(whats_new_stops, 'DESKTOP',
                        [replace(here[0], version=rules.NEXT_DESKTOP), replace(here[1], version='9.0.0')])
    monkeypatch.setenv(rules.PREVIEW_ENV, preview)
    monkeypatch.setattr(whats_new, '_read_app_config', lambda: pytest.fail('the settings were read'))
    whats_new.reader_state()
    news = whats_new.News(WINDOW)
    assert [stop.key for stop in news.for_the_bar()] == [here[0].key]
    assert news.running == preview and news.since() == APP_VERSION
    news.bar_was_shown()
    news.acknowledge()
    assert not news.for_the_bar()
    assert cfg.writes == []


# -- the data -------------------------------------------------------------------------------------

def test_every_gate_a_stop_names_has_an_answer():
    from shared.whats_new_stops import DESKTOP
    assert {stop.needs for stop in DESKTOP} - {''} <= set(whats_new.GATES)
    for gate in whats_new.GATES:
        assert whats_new.is_ready(SimpleNamespace(), gate) in (True, False)
    assert whats_new.is_ready(WINDOW, 'catalogue')
    with pytest.raises(ValueError):
        whats_new.is_ready(WINDOW, 'other')


def test_a_key_in_a_hebrew_sentence_keeps_its_sign_at_its_end():
    """"Ctrl+/" and "A+" end in a sign, which the Hebrew after it would take to its other side."""
    from shared.whats_new_stops import DESKTOP
    for stop in DESKTOP:
        for text in (stop.title[1], stop.text[1], *(stop.was or ())[1:]):
            assert not re.search(r'[A-Za-z0-9][A-Za-z0-9+]*[/+\u2212-](?![A-Za-z0-9/\u200e])', text), (stop.key, text)
