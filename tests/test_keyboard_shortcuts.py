# -*- coding: utf-8 -*-
"""The website's keyboard shortcuts and their card (web/keyboard_shortcuts.py).

The card lists only shortcuts that exist: for each row, the script that handles its
key is read here. The browse page's keys follow the page's direction and work on a
Hebrew layout; none fires with Ctrl/Alt/Cmd (Ctrl+F used to toggle full screen).
"""
from __future__ import annotations

import re
from pathlib import Path

from shared.genizah_translations import TRANSLATIONS
from web import keyboard_shortcuts as ks

REPO = Path(ks.__file__).resolve().parents[1]
SHORTCUTS_JS = (REPO / 'web' / 'static' / 'js' / 'shortcuts.js').read_text(encoding='utf-8')
BLAU_JS = (REPO / 'web' / 'static' / 'js' / 'blau_lookup.js').read_text(encoding='utf-8')
# browse.py and the bars it draws through browse_toolbars.py (the image's tools, design review 2026-12)
BROWSE = ((REPO / 'web' / 'pages' / 'browse.py').read_text(encoding='utf-8')
          + (REPO / 'web' / 'pages' / 'browse_toolbars.py').read_text(encoding='utf-8'))
SEARCH = (REPO / 'web' / 'pages' / 'search.py').read_text(encoding='utf-8')
HOME = (REPO / 'web' / 'pages' / 'home.py').read_text(encoding='utf-8')
SEARCH_RESULTS = (REPO / 'web' / 'pages' / 'search_results.py').read_text(encoding='utf-8')
MAIN = (REPO / 'web' / 'main.py').read_text(encoding='utf-8')
READING = (REPO / 'web' / 'pages' / 'browse_reading.py').read_text(encoding='utf-8')


def _browse_key_script() -> str:
    start = BROWSE.index('# Keyboard shortcuts (listed on the card')
    return BROWSE[start:BROWSE.index("'''.replace('__BROWSE_RTL__'", start)]


def test_every_string_on_the_card_has_its_hebrew():
    for text in ks.strings(dictionaries=True):
        assert TRANSLATIONS.get(text, '').strip(), text


def test_the_page_arrows_follow_the_page_direction():
    def keys(rtl):
        rows = dict((text, k) for title, section in ks.sections(rtl, False)
                    if title == 'Browse by Shelfmark' for k, text in section)
        return rows['Next Page'], rows['Previous Page']

    assert keys(rtl=True) == (('←',), ('→',))
    assert keys(rtl=False) == (('→',), ('←',))
    script = _browse_key_script()
    assert "if (e.key === 'ArrowLeft') action = rtl ? 'next' : 'prev';" in script
    assert "else if (e.key === 'ArrowRight') action = rtl ? 'prev' : 'next';" in script
    assert ".replace('__BROWSE_RTL__', 'true' if is_rtl() else 'false')" in BROWSE


def test_every_browse_row_on_the_card_has_its_key_in_the_page_script():
    script = _browse_key_script()
    for action, key_test in (('zoom-in', "e.key === '+'"), ('zoom-out', "e.key === '-'"),
                             ('zoom-reset', "e.code === 'Digit0'")):
        assert key_test in script, action
        assert f"action = '{action}'" in script, action
        assert f'data-action="{action}"' in BROWSE, f'no button carries data-action="{action}"'
    # F: the reading mode, by the green card's button (web/pages/browse_reading.py); over the
    # image's own full screen, out of that first, by the image's button.
    from web.pages import browse_reading
    assert browse_reading.ACTION == 'reading'
    assert "e.code === 'KeyF'" in script and "action = 'reading'" in script
    assert 'data-action="{ACTION}"' in READING
    assert ("if (action === 'reading' && document.querySelector('.fullscreen-mode')) action = 'fullscreen';"
            in script)
    assert 'data-action="fullscreen"' in BROWSE


def test_esc_leaves_the_reading_mode_by_its_exit_button():
    """The card's Esc row: the bar's Exit, after the dictionary's panel has had the key (an Esc
    it took closes the panel only)."""
    from web.pages import browse_reading
    rows = dict((text, k) for title, section in ks.sections(False, False)
                if title == 'Browse by Shelfmark' for k, text in section)
    assert rows['Reading mode'] == ('F',) and rows['Exit reading mode'] == ('Esc',)
    script = _browse_key_script()
    esc = script.index("if (e.key === 'Escape') {")
    exit_click = f"document.querySelector('[{browse_reading.EXIT_ATTR}]')?.click();"
    assert exit_click in script[esc:script.index('return;', esc)]
    assert 'if (!e.defaultPrevented)' in script[esc:script.index(exit_click)]


def test_the_quick_view_rows_match_its_key_script():
    from web.components import result_keys
    script = result_keys._RESULT_KEYS_JS
    for rtl, (next_key, prev_key) in ((True, ('←', '→')), (False, ('→', '←'))):
        rows = dict(next(rows for title, rows in ks.sections(rtl, False) if title == 'Quick View'))
        rows = {text: keys for keys, text in rows.items()}
        assert rows == {'Next result': (next_key,), 'Previous result': (prev_key,),
                        'Next Page': ('Shift', next_key), 'Previous Page': ('Shift', prev_key),
                        'Fullscreen': ('F',), 'Browse the shelfmark': ('Enter',)}, rows
    # in Hebrew (rtl) the next one is to the left; Shift moves by page; F, by its key too
    assert "const forward = (e.key === 'ArrowLeft') === rtl;" in script
    assert "(forward ? 'next' : 'prev') + (e.shiftKey ? '-page' : '-result')" in script
    assert "e.code === 'KeyF'" in script and "isF ? 'fullscreen'" in script
    assert "const isEnter = e.key === 'Enter';" in script and "isEnter ? 'browse'" in script
    for name in ('next-result', 'prev-result', 'next-page', 'prev-page', 'fullscreen', 'browse'):
        assert f'{{QUICK_VIEW_KEY_ATTR}}={name}' in SEARCH_RESULTS, f'no Quick View button is {name}'


def test_the_compare_rows_are_the_same_keys():
    """Compare listens with Quick View's own script; its buttons are the four the arrows press."""
    for rtl, (next_key, prev_key) in ((True, ('←', '→')), (False, ('→', '←'))):
        rows = dict(next(rows for title, rows in ks.sections(rtl, False) if title == 'Compare (Joins Lab)'))
        assert rows == {(next_key,): 'Next result', (prev_key,): 'Previous result',
                        ('Shift', next_key): 'Next image', ('Shift', prev_key): 'Previous image', ('Esc',): 'Close'}
    compare = (REPO / 'web' / 'components' / 'compare_modal.py').read_text(encoding='utf-8')
    viewer = (REPO / 'web' / 'components' / 'anchor_viewer.py').read_text(encoding='utf-8')
    for name, source in (('next-result', compare), ('prev-result', compare), ('next-page', viewer), ('prev-page', viewer)):
        assert f'{{RESULT_KEY_ATTR}}={name}' in source, name


def test_prev_and_next_point_where_they_lead():
    """‹ › are mirrored in Hebrew text, so they stand in it as in English: before Prev and after Next."""
    assert TRANSLATIONS['‹ Prev'].startswith('‹ ') and TRANSLATIONS['Next ›'].endswith(' ›')


def test_the_browse_keys_leave_the_browser_s_own_shortcuts_alone():
    script = _browse_key_script()
    for guard in ('if (e.ctrlKey || e.altKey || e.metaKey) return;',
                  # With the shortcuts card (or any dialog or menu) open, F, 0
                  # and the arrows must not reach the manuscript behind it.
                  "if (document.querySelector('.q-dialog, .q-menu')) return;"):
        assert guard in script, guard
        assert script.index(guard) < script.index("action = 'reading'")


def test_the_buttons_tooltips_name_their_keys():
    for snippet in ("tooltip(f'{tr(\"Zoom in\")} (+)')", "tooltip(f'{tr(\"Zoom out\")} (−)')",
                    "tooltip(f'{tr(\"Reset View\")} (0)')",
                    "tooltip(f'{tr(\"Next Page\")} (", "tooltip(f'{tr(\"Previous Page\")} ("):
        assert snippet in BROWSE, snippet
    # F is the reading mode's now; the image's full screen is its button's alone
    assert "f'{tr(\"Reading mode\")} (F)')" in READING
    assert "tooltip(f'{tr(\"Exit reading mode\")} (Esc)')" in READING
    assert "tooltip(f'{tr(\"Fullscreen Image\")} (F)')" not in BROWSE


def test_question_mark_and_slash_are_handled_on_every_page():
    assert f"var TRIGGER = '.{ks.TRIGGER_CLASS}';" in SHORTCUTS_JS
    assert f"var EVENT = '{ks.SHORTCUT_EVENT}';" in SHORTCUTS_JS
    assert f"var PRIMARY = '[{ks.PRIMARY_SEARCH_ATTR}]';" in SHORTCUTS_JS
    assert "event.key === '?' || (event.code === 'Slash' && event.shiftKey)" in SHORTCUTS_JS
    assert "event.key === '/' || event.code === 'Slash'" in SHORTCUTS_JS
    # Never while typing in a box, never over a dialog, never with a modifier.
    assert 'if (inABox(event.target) || inABox(document.activeElement)) return;' in SHORTCUTS_JS
    assert "if (document.querySelector('.q-dialog, .q-menu')) return;" in SHORTCUTS_JS
    assert 'event.ctrlKey || event.altKey || event.metaKey' in SHORTCUTS_JS
    # The layout loads the script together with the trigger the card opens from
    # (shared, it ran on the layout-less routes, where "?" found no trigger).
    layout = MAIN[MAIN.index('def create_layout('):]
    assert 'ui.add_head_html(_shortcuts_head_html())' in layout
    assert 'ui.add_head_html(_shortcuts_head_html(), shared=True)' not in MAIN
    assert "shortcuts_trigger = ui.element('div').classes(f'{TRIGGER_CLASS} hidden')" in MAIN
    assert 'shortcuts_trigger.on(SHORTCUT_EVENT, lambda _e: open_shortcuts_card())' in MAIN


def test_slash_finds_the_page_s_own_search_box():
    """Quasar puts the attribute on the <input> itself (a script that looked
    inside it and fell back to the header box on /search)."""
    assert "(el.tagName === 'INPUT' || el.tagName === 'TEXTAREA') ? el" in SHORTCUTS_JS
    assert re.search(r"'outlined dense clearable data-ux-enter=search_results data-no-loading-bar'\s*"
                     r"' data-gs-primary-search'", SEARCH)
    assert "'outlined rounded data-gs-primary-search'" in HOME
    # In PGP Tags mode the query box is hidden and the tag selector shows: "/" goes to the first
    # VISIBLE marked box, and the selector is marked too.
    assert re.search(r"'outlined dense clearable use-input input-debounce=\"200\"'\s*"
                     r"' data-gs-primary-search'", SEARCH)
    assert 'var marked = document.querySelectorAll(PRIMARY);' in SHORTCUTS_JS
    assert 'if (visible(field)) return field;' in SHORTCUTS_JS
    assert 'document.querySelector(PRIMARY)' not in SHORTCUTS_JS


def test_the_dictionary_rows_match_the_key_script():
    """D or M tapped then a click, Alt + a click, selected words + D, Esc."""
    assert "event.code === 'KeyD' || event.code === 'KeyM'" in BLAU_JS
    assert "var viaAlt = event.altKey" in BLAU_JS and "if (event.key === 'Escape') {" in BLAU_JS
    with_dict = [row for _, rows in ks.sections(False, True) for row in rows]
    without = [row for _, rows in ks.sections(False, False) for row in rows]
    for row in ((('D', 'or', 'M', 'then', 'click'), 'Look up a word in the dictionaries'),
                (('Alt', 'click'), 'Look up a word in the dictionaries'),
                (('Select words', 'D'), 'Look up the selected words'), (('Esc',), 'Close the dictionary')):
        assert row in with_dict and row not in without, row


def test_no_plus_beside_or_and_then():
    """"D or M then click" is pressed one after the other, not together."""
    assert set(ks.CONNECTORS) <= set(ks.PLAIN_WORDS)
    src = (REPO / 'web' / 'keyboard_shortcuts.py').read_text(encoding='utf-8')
    assert 'if i and key not in CONNECTORS and keys[i - 1] not in CONNECTORS:' in src


def test_the_space_rows_match_the_search_page_script():
    assert "if (e.key !== ' ') return;" in SEARCH
    assert 'window.scrollBy(0, e.shiftKey ? -page : page);' in SEARCH


def test_head_html_loads_the_script_versioned_by_its_content(monkeypatch, tmp_path):
    line = ks.head_html()
    assert line.startswith('<script src="/static/js/shortcuts.js?v=') and ' defer>' in line
    monkeypatch.setattr(ks, '_JS_PATH', tmp_path / 'missing.js')
    assert ks.head_html() == ''
