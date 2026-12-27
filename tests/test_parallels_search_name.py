# -*- coding: utf-8 -*-
"""One name in both apps: Parallels Search / חיפוש מקבילות (the desktop's Composition Search and
the website's Find Parallels until 2026-12).

The words only; where the buttons sit and when the link under the results shows
are tested on real widgets in tests/test_parallels_search_layout_qt.py.
"""
from __future__ import annotations

import ast
import glob
import io
import os
import re

from shared.genizah_translations import TRANSLATIONS

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with io.open(os.path.join(ROOT, rel), encoding='utf-8') as fh:
        return fh.read()


def test_the_tab_takes_the_name_its_own_help_button_already_used_in_hebrew():
    """The Hebrew already said חיפוש מקבילות on the tab's help button and history
    menu while the tab said חיפוש חיבורים; the tab now says the same."""
    src = _read('genizah_app.py')
    assert 'self.tabs.addTab(self.composition_tab, tr("Parallels Search"))' in src
    assert TRANSLATIONS['Parallels Search'] == 'חיפוש מקבילות'
    assert 'מקבילות' in TRANSLATIONS['Composition Help']   # the help button, unchanged


def test_no_on_screen_string_in_the_desktop_names_composition_search():
    """The scholarly sense stays ("Same composition", "texts your composition
    quotes"); the tool's old name goes from every string the desktop shows."""
    pattern = re.compile(r'''tr\(\s*(["'])((?:(?!\1).)*?)\1''', re.S)
    files = ['genizah_app.py', 'desktop/parallels_tab.py', 'desktop/shortcuts_dialog.py',
             'desktop/startup_tips.py', 'desktop/settings_dialogs.py']
    for rel in files:
        for m in pattern.finditer(_read(rel)):
            text = m.group(2)
            if text == 'Formerly Composition Search':   # the hover that names the old one
                continue
            assert 'Composition Search' not in text and 'composition search' not in text, (rel, text)
    for rel in ('desktop/shortcuts_dialog.py', 'desktop/startup_tips.py'):
        assert 'Composition Search' not in _read(rel), rel


def _tr_texts(rel):
    """The text of every tr() call in a file: a literal split over several lines is read whole,
    and an f-string's {placeholders} are left out (they are names in the code, not words)."""
    for node in ast.walk(ast.parse(_read(rel))):
        if not (isinstance(node, ast.Call) and node.args):
            continue
        if (getattr(node.func, 'id', None) or getattr(node.func, 'attr', None)) != 'tr':
            continue
        arg = node.args[0]
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            yield arg.value
        elif isinstance(arg, ast.JoinedStr):
            yield ''.join(v.value for v in arg.values if isinstance(v, ast.Constant))


def test_no_parallels_search_text_says_composition():
    """The check above looks for "Composition Search" only, and so missed the website's
    "Composition History", "Composition restored from history" and "Composition reset".
    No tr() text in either app's Parallels Search code says "composition" now, except in the
    scholarly sense: a join's relation, the texts a composition quotes, and the hover that
    names the old tool."""
    scholarly = ('Same composition', 'texts your composition quotes', 'Formerly Composition Search')
    files = sorted({'genizah_app.py', 'desktop/parallels_tab.py', 'desktop/compound_ui.py',
                    *(os.path.relpath(p, ROOT).replace(os.sep, '/')
                      for pat in ('web/pages/parallels*.py', 'desktop/passage_*.py')
                      for p in glob.glob(os.path.join(ROOT, pat)))})
    assert 'web/pages/parallels.py' in files
    for rel in files:
        for text in _tr_texts(rel):
            if 'composition' in text.lower():
                assert any(s in text for s in scholarly), (rel, text)
    for key in ('Parallels Search History', 'No Parallels Search history', 'Search restored from history',
                'Re-running Parallels Search from history', 'Parallels Search reset'):
        assert "tr('%s')" % key in _read('web/pages/parallels.py'), key
        assert 'חיבור' not in TRANSLATIONS[key] and 'הרכב' not in TRANSLATIONS[key], key
    for key in ('Parallels Search History', 'No Parallels Search history',
                'Re-running Parallels Search from history', 'Parallels Search reset'):
        assert 'חיפוש מקבילות' in TRANSLATIONS[key], key
    for gone in ('Composition History', 'No composition history', 'Composition restored from history',
                 'Re-running composition from history', 'Composition reset'):
        assert gone not in TRANSLATIONS, gone


def test_the_run_button_never_reads_analyze():
    """It read "Analyze" at start-up and "Analyze Composition" after every run."""
    src = _read('genizah_app.py')
    assert 'tr("Analyze")' not in src and 'tr("Analyze Composition")' not in src
    assert src.count('self.btn_comp_run.setText(tr("Search"))') == 2   # both resets after a run
    # The main action's look, from the one stylesheet: built, and both resets.
    assert src.count('theme.set_role(self.btn_comp_run, theme.PRIMARY_ROLE)') == 3
    assert 'self.btn_comp_run.setStyleSheet(' not in src


def test_every_new_string_has_its_hebrew():
    for key in ("Parallels Search", "Search", "Title of your text", "Recent Parallels searches",
                "Clear and start a new Parallels search", "No Parallels Search history",
                "A Parallels search was interrupted last time. Resume from where it stopped?",
                "Parallels_Report", "PARALLELS REPORT SUMMARY", "No results to export.",
                "No parallels found.", "Grouping results...", "Untitled",
                "Library Hide filter not applied to Search or Parallels Search",
                "Search again with the results", "Search again with the ticked results",
                "Search again with the full text of the pages found added to yours, to reach "
                "copies your text alone does not find. Tick results first to use only those.",
                "Formerly Composition Search",
                "Open a section, with the cursor in its results (Search, Parallels Search) or its search box",
                "Stop a running search (Search, Parallels Search)",
                "Open the result (Search, Parallels Search, Personal Lists)"):
        he = TRANSLATIONS.get(key)
        assert he, key
        assert 'חיבורים' not in he or key == "Formerly Composition Search", (key, he)


def test_the_startup_tips_and_the_settings_hint_are_translated():
    from desktop import startup_tips
    for tip in startup_tips.TIPS:
        if 'Parallels Search' in tip.text:
            assert 'חיפוש מקבילות' in TRANSLATIONS[tip.text], tip.key


def test_help_says_the_new_name_and_once_the_old_one():
    """Searching Help for the old name still lands on the section, and nowhere else."""
    html = _read('Help.html')
    assert '<h2 id="parallels">Parallels Search</h2>' in html and '<h2 id="parallels">חיפוש מקבילות</h2>' in html
    assert html.count('<a name="composition">') == 2       # where "?" and old links lead
    assert html.count('Composition Search') == 1 and 'Formerly called Composition Search' in html
    assert html.count('חיפוש חיבורים') == 1 and 'לשעבר "חיפוש חיבורים"' in html


def test_help_describes_the_buttons_where_they_are_now():
    html = _read('Help.html')
    for gone in ('Full Recursive Search', 'Recursive Search in Results',
                 'חיפוש רקורסיבי מלא', 'חיפוש רקורסיבי בתוצאות'):
        assert gone not in html, gone
    assert '<strong>Search again with the results</strong>' in html
    assert '<strong>חפש שוב בעזרת התוצאות</strong>' in html


def test_the_website_calls_the_page_by_the_same_name():
    """The website's menu, page heading, home card and Help say Parallels Search too; only its run
    button keeps "Find Parallels", which names the action. (The menu, rendered:
    tests/render_smoke/test_sidebar_render_smoke.py.)"""
    assert "('/parallels', tool_icon('parallels'), tr('Parallels Search'), None)" in _read('web/main.py')
    assert "h1(tr('Parallels Search')" in _read('web/pages/parallels.py')
    assert "_tool_card('/parallels', tool_icon('parallels'), tr('Parallels Search')," in _read('web/pages/home.py')
    for rel in ('web/pages/home.py', 'web/pages/parallels.py'):
        assert 'Composition Search' not in _read(rel), rel
    from help_texts import shown
    english, hebrew = shown('web', 'en'), shown('web', 'he')
    assert 'Find Parallels' not in english and 'מציאת מקבילות' not in hebrew
    # The old desktop name once in each language, so searching Help for it lands on the section.
    assert english.count('Composition Search') == 1 and hebrew.count('חיפוש חיבורים') == 1


def test_the_letter_level_texts_and_the_responsa_hint_say_parallels_search():
    """Four texts #273's file list did not cover: the first-start window's caption, the offer of
    the letter-level index, its line in the Data Manager, and Responsa's "too long" hint (both apps)."""
    from desktop import first_run_data, passage_offer
    from shared import data_catalog, responsa_match
    letter = next(s for s in data_catalog.SPECS if s.name == data_catalog.LETTER_LEVEL_NAME)
    for en in (first_run_data.LETTER_CAPTION, passage_offer.BODY, letter.powers,
               responsa_match.PATTERN_REFUSAL_TEXT):
        assert 'Composition Search' not in en and 'Parallels Search' in en, en
        he = TRANSLATIONS[en]
        assert 'חיפוש מקבילות' in he and 'חיבורים' not in he, he
    assert 'New Composition Search' not in TRANSLATIONS
