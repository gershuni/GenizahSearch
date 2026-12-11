# -*- coding: utf-8 -*-
"""NiceGUI's "Connection lost" notice: readable in every theme, small, late, and in Hebrew.

Three complaints about one element (2026-12-11), each reproduced in Chromium
against the real app before anything was changed:

* unreadable in the dark theme -- nicegui.css paints ``.nicegui-error-popup``
  white under ``body--light``, which is Quasar's light mode; this site's themes
  are ``data-theme`` and Quasar's dark mode is never on, so the dark theme's
  text (rgb 241,245,249) sat on white: 1.10:1;
* annoying -- a 256 x 103 px card over the sidebar's last buttons, 2 s after
  any drop, and already up when a visitor came back to a tab;
* English on a Hebrew page -- NiceGUI translates it only for ``ui.run``'s
  language, which this site does not set.

A stylesheet cannot be run here, so the CSS is pinned as text: the rules that
fix each complaint, and the rules of the INSTALLED nicegui.css they are written
against, so an upgrade that changes the notice fails here. The Hebrew swap is a
script and IS run, in Node. After the change, in Chromium: 9.85:1 (13.35:1 for
the bold line) in the dark theme, 36 px high, shown after 5.5 s.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import nicegui
import pytest
from nicegui import translations as nicegui_translations

import web.connection_notice as notice
from shared.genizah_translations import TRANSLATIONS

ROOT = Path(__file__).resolve().parents[1]
NICEGUI = Path(nicegui.__file__).resolve().parent
CSS = (ROOT / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')
_HEBREW = range(0x0590, 0x0600)


def _rule(selector: str) -> str:
    """The declarations of the one rule in common.css with exactly this selector."""
    found = re.findall(r'(?:^|\}|\*/)\s*' + re.escape(selector) + r'\s*\{([^}]*)\}', CSS)
    assert len(found) == 1, (selector, len(found))
    return found[0]


# --- the colours ------------------------------------------------------------------------------


def test_the_notice_takes_its_colours_from_the_theme_not_from_quasars_dark_mode():
    card = _rule('body .nicegui-error-popup')
    # nicegui.css's ".body--light .nicegui-error-popup" is more specific than this selector.
    assert 'background-color: var(--bg-card) !important;' in card
    assert 'color: var(--text-secondary);' in card
    assert 'border: 1px solid var(--border-medium);' in card
    assert 'color: var(--text-primary);' in _rule('body .nicegui-error-popup > span:first-child')
    # No rule here may hang the notice's colours on Quasar's dark mode again.
    without_comments = re.sub(r'/\*.*?\*/', '', CSS, flags=re.S)
    selectors = re.findall(r'([^{}]*nicegui-error-popup[^{}]*)\{', without_comments)
    assert len(selectors) >= 7, selectors
    for selector in selectors:
        assert 'body--dark' not in selector and 'body--light' not in selector, selector


@pytest.mark.parametrize('theme', [':root', '[data-theme="parchment"]', '[data-theme="dark"]'])
def test_every_theme_defines_the_variables_the_notice_uses(theme):
    blocks = re.findall(r'(?:^|\n)' + re.escape(theme) + r' \{([^}]*)\}', CSS)
    assert blocks, theme
    defined = set(re.findall(r'(--[a-z-]+):', '\n'.join(blocks)))
    # (--shadow-md is the light theme's in parchment too: only :root and dark define it.)
    needed = {'--bg-card', '--text-primary', '--text-secondary', '--text-muted', '--border-medium'}
    assert needed <= defined, (theme, needed - defined)


def test_the_site_still_never_turns_quasars_dark_mode_on():
    """If it ever does, body--dark appears and nicegui.css's black rule is in play: look again."""
    main = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8')
    run_call = main[main.rindex('ui.run('):]
    assert 'dark=' not in run_call
    assert 'ui.dark_mode(' not in main


# --- small, and late --------------------------------------------------------------------------


def test_connection_lost_is_one_line_at_the_bottom_centre():
    line = _rule('#popup.nicegui-error-popup')
    for declaration in ('left: 50%;', 'right: auto;', 'transform: translateX(-50%);',
                        'flex-direction: row;', 'white-space: nowrap;', 'border-radius: 9999px;'):
        assert declaration in line, declaration
    assert 'max-width: calc(100vw - 1.5rem);' in line, 'a phone must not get a line wider than its screen'


def test_it_waits_five_seconds_and_goes_at_once():
    assert 'transition-delay: 5000ms;' in _rule('#popup.nicegui-error-popup[aria-hidden="false"]')
    # reconnect_backoff.js starts the delay over by hiding the notice and showing it again:
    # that only works if the hide is not itself a half-second fade.
    assert 'transition-duration: 0s;' in _rule('#popup.nicegui-error-popup[aria-hidden="true"]')
    script = (ROOT / 'web' / 'static' / 'js' / 'reconnect_backoff.js').read_text(encoding='utf-8')
    assert "document.getElementById('popup')" in script and 'getComputedStyle' in script


def test_the_spinner_stops_for_reduced_motion():
    assert re.search(r'@media \(prefers-reduced-motion: reduce\) \{\s*'
                     r'#popup\.nicegui-error-popup > span:first-child::before \{ animation: none; \}', CSS)


# --- Hebrew -----------------------------------------------------------------------------------


def test_the_english_is_exactly_what_nicegui_writes():
    english = nicegui_translations.translations['en-US']
    assert notice.NOTICES == {
        'popup': (english['connection_lost'], english['trying_to_reconnect']),
        'too_long_message_popup': (english['message_too_long'], english['message_too_long_body']),
    }
    assert 'he' not in nicegui_translations.translations, \
        'NiceGUI now has Hebrew of its own: is web/connection_notice.py still needed?'


def test_every_line_has_hebrew_in_the_translation_table():
    for lines in notice.NOTICES.values():
        for line in lines:
            assert any(ord(ch) in _HEBREW for ch in TRANSLATIONS.get(line, '')), line
    assert notice.texts() == {'he': {
        'popup': ['החיבור נותק.', 'מנסה להתחבר מחדש...'],
        'too_long_message_popup': ['ההודעה ארוכה מדי', 'ההודעה גדולה מדי למשלוח.'],
    }}


def test_head_html_is_one_inline_script_on_every_page():
    html = notice.head_html()
    assert re.findall(r'<script[^>]*>', html) == ['<script>'] and html.count('</script>') == 1
    assert html.count('</') == 1, 'a "</" inside the script would end it'
    assert 'החיבור נותק.' in html, 'the Hebrew is written as text, not as escapes'
    main = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8')
    assert 'from web.connection_notice import head_html as _connection_notice_head_html' in main
    # Shared: /privacy-extension and /reset-hints add no head of their own.
    assert 'ui.add_head_html(_connection_notice_head_html(), shared=True)' in main


_NODE_HARNESS = r"""
const vm = require('vm');
const cases = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const out = [];
for (const c of cases) {
  const make = (lines) => ({ spans: lines.map((text) => ({ textContent: text })),
                             getElementsByTagName(tag) { return tag === 'span' ? this.spans : []; } });
  const elements = {};
  for (const id of c.present) elements[id] = make(c.english[id]);
  const waiting = [];
  const document = {
    documentElement: { lang: c.lang },
    readyState: c.ready,
    getElementById: (id) => elements[id] || null,
    addEventListener: (type, fn) => { if (type === 'DOMContentLoaded') waiting.push(fn); },
  };
  vm.runInContext(c.script, vm.createContext({ document }));
  const before = Object.fromEntries(Object.entries(elements).map(([id, el]) => [id, el.spans.map((s) => s.textContent)]));
  for (const fn of waiting) fn();
  const after = Object.fromEntries(Object.entries(elements).map(([id, el]) => [id, el.spans.map((s) => s.textContent)]));
  out.push({ before, after, waited: waiting.length });
}
process.stdout.write(JSON.stringify(out));
"""


@pytest.mark.skipif(shutil.which('node') is None, reason='node is not installed')
def test_the_script_writes_hebrew_on_a_hebrew_page_and_leaves_an_english_one_alone(tmp_path):
    script = re.search(r'<script>(.*)</script>', notice.head_html(), re.S).group(1)
    english = {element_id: list(lines) for element_id, lines in notice.NOTICES.items()}
    hebrew = notice.texts()['he']
    base = {'script': script, 'english': english, 'present': list(english)}
    harness = tmp_path / 'harness.js'
    harness.write_text(_NODE_HARNESS, encoding='utf-8')
    proc = subprocess.run(['node', str(harness)], capture_output=True, text=True, encoding='utf-8', timeout=60,
                          input=json.dumps([
                              dict(base, lang='he', ready='loading'),    # in <head>: the body is not parsed yet
                              dict(base, lang='he', ready='complete'),
                              dict(base, lang='en', ready='loading'),
                              dict(base, lang='', ready='loading'),
                              dict(base, lang='he-IL', ready='loading'),
                              dict(base, lang='he', ready='loading', present=['popup']),  # one notice missing
                          ]))
    assert proc.returncode == 0, proc.stderr
    in_head, late, en, no_lang, region, one_missing = json.loads(proc.stdout)
    assert in_head['waited'] == 1 and in_head['before'] == english, 'it must wait for the document'
    assert in_head['after'] == hebrew
    assert late['waited'] == 0 and late['before'] == hebrew
    assert en['after'] == english and no_lang['after'] == english
    assert region['after'] == hebrew
    assert one_missing['after'] == {'popup': hebrew['popup']}


# --- the installed NiceGUI --------------------------------------------------------------------


def test_the_installed_nicegui_still_draws_the_notice_the_way_these_rules_expect():
    css = (NICEGUI / 'static' / 'nicegui.css').read_text(encoding='utf-8')
    for expected in (
        '.body--light .nicegui-error-popup {\n  background-color: white;',   # the rule the dark theme met
        '.body--dark .nicegui-error-popup {\n  background-color: black;',
        '#popup[aria-hidden="false"] {\n  transition-delay: 2000ms;',        # 5 s here
        '.nicegui-error-popup:dir(ltr) {\n  left: 0;',                       # centred here
        '.nicegui-error-popup:dir(rtl) {\n  right: 0;',
        '.nicegui-error-popup > span:first-child::before {\n  content: "⚠️";',  # the spinner here
        'transition-duration: 500ms;',
    ):
        assert expected in css, expected
    template = (NICEGUI / 'templates' / 'index.html').read_text(encoding='utf-8')
    for element_id, (first, second) in (('popup', ('connection_lost', 'trying_to_reconnect')),
                                        ('too_long_message_popup', ('message_too_long', 'message_too_long_body'))):
        assert re.search(
            r'<div id="' + element_id + r'" class="nicegui-error-popup" aria-hidden="true">\s*'
            r'<span>\{\{ translations\.' + first + r' \}\}</span>\s*'
            r'<span>\{\{ translations\.' + second + r' \}\}</span>\s*</div>', template), element_id
