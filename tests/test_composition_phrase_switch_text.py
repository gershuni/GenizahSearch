"""What the apps and the public API say Max frequency counts, under each state of
COMPOSITION_PHRASE_CANDIDATES_ENABLED.

Off (the default): pages among a chunk's first 50 that hold its words, so 50 or more never
filters -- the "?" says so, and so does the API's description of ``max_freq``. On: pages
holding the verified phrase, at any value -- the "?" drops the line about 50 and says a page
with a less common run stays in the results. (/api/parallels's ``max_freq_counts`` echo is
tested in tests/test_parallels_api.py, beside its fixtures.)
"""
import os
import subprocess
import sys

import pytest

from shared import option_help as oh
from shared.composition_phrase_switch import (
    COUNTS_PHRASE, COUNTS_WORDS, SWITCH_ENV, max_freq_counts, phrase_candidates_enabled,
)
from shared.genizah_translations import TRANSLATIONS

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIFTY = 'at 50 or more, nothing is filtered this way'


@pytest.mark.parametrize('value,on', [(None, False), ('0', False), ('false', False), ('', False),
                                      ('1', True), ('true', True), ('ON', True), (' yes ', True)])
def test_the_switch_reads_the_environment_on_every_call(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv(SWITCH_ENV, raising=False)
    else:
        monkeypatch.setenv(SWITCH_ENV, value)
    assert phrase_candidates_enabled() is on
    assert max_freq_counts() == (COUNTS_PHRASE if on else COUNTS_WORDS)


def test_off_the_help_keeps_the_line_about_fifty(monkeypatch):
    monkeypatch.delenv(SWITCH_ENV, raising=False)
    e = oh.entry('max_frequency')
    assert e is oh.BY_KEY['max_frequency']
    assert any(FIFTY in ln.text for ln in e.lines)
    assert FIFTY in oh.help_markdown(oh.CHUNK, oh.WEB, str)


def test_on_the_help_says_pages_holding_the_phrase(monkeypatch):
    monkeypatch.setenv(SWITCH_ENV, '1')
    e = oh.entry('max_frequency')
    assert e is oh.PHRASE_ENTRIES[0] and e.anchor == oh.BY_KEY['max_frequency'].anchor
    assert 'in this order' in e.lead
    assert not any('50' in ln.text for ln in e.lines)
    assert any('less common run of words' in ln.text for ln in e.lines)
    md = oh.help_markdown(oh.CHUNK, oh.WEB, str)
    assert FIFTY not in md and 'in this order' in md


def test_the_phrase_help_has_hebrew_and_counts_as_a_table_string():
    for e in oh.PHRASE_ENTRIES:
        for text in [e.name, e.lead] + [ln.text for ln in e.lines]:
            assert text in oh.strings()
            assert text in TRANSLATIONS and TRANSLATIONS[text] != text


@pytest.mark.parametrize('rel', ['desktop/option_help.py', 'web/components/option_help.py'])
def test_both_apps_take_the_entry_through_entry(rel):
    """The "?" of each app reads oh.entry(), which follows the switch, never BY_KEY."""
    with open(os.path.join(REPO, rel), encoding='utf-8') as fh:
        src = fh.read()
    assert 'oh.entry(' in src and 'BY_KEY' not in src


def _description(switch):
    env = {k: v for k, v in os.environ.items() if k != SWITCH_ENV}
    if switch:
        env[SWITCH_ENV] = switch
    env.setdefault('GENIZAH_STORAGE_SECRET', 'x' * 40)
    code = ("import web.search_api as m; d = m.ParallelsRequest.model_fields['max_freq'].description; "
            "print('PHRASE' if d == m._MAX_FREQ_PHRASE_DOC else 'WORDS' if d == m._MAX_FREQ_WORDS_DOC else '?')")
    out = subprocess.run([sys.executable, '-c', code], cwd=REPO, env=env, capture_output=True, text=True,
                         timeout=300)
    assert out.returncode == 0, out.stderr[-2000:]
    return out.stdout.strip().splitlines()[-1]


def test_the_api_describes_max_freq_as_the_server_counts_it():
    assert _description(None) == 'WORDS'
    assert _description('1') == 'PHRASE'


def test_the_words_description_is_the_one_the_api_always_had():
    import web.search_api as m
    assert m._MAX_FREQ_WORDS_DOC.endswith(
        'so any max_freq >= 50 can never fire and behaves exactly like None.')
    assert '50' not in m._MAX_FREQ_PHRASE_DOC
