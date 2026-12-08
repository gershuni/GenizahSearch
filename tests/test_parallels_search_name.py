# -*- coding: utf-8 -*-
"""Composition Search is Parallels Search on the desktop, as on the website.

The words only; where the buttons sit and when the link under the results shows
are tested on real widgets in tests/test_parallels_search_layout_qt.py.
"""
from __future__ import annotations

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


def test_the_run_button_never_reads_analyze():
    """It read "Analyze" at start-up and "Analyze Composition" after every run."""
    src = _read('genizah_app.py')
    assert 'tr("Analyze")' not in src and 'tr("Analyze Composition")' not in src
    assert src.count('self.btn_comp_run.setText(tr("Search"))') == 2   # both resets after a run
    assert src.count('self.btn_comp_run.setStyleSheet(parallels_tab.RUN_STYLE)') == 3   # built, and both resets
    assert 'font-weight: bold' in _read('desktop/parallels_tab.py')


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
    assert '<h2 id="composition">Parallels Search</h2>' in html
    assert '<h2 id="composition">חיפוש מקבילות</h2>' in html
    assert html.count('Composition Search') == 1 and 'Formerly called Composition Search' in html
    assert html.count('חיפוש חיבורים') == 1 and 'לשעבר "חיפוש חיבורים"' in html


def test_help_describes_the_buttons_where_they_are_now():
    html = _read('Help.html')
    for gone in ('Full Recursive Search', 'Recursive Search in Results',
                 'חיפוש רקורסיבי מלא', 'חיפוש רקורסיבי בתוצאות'):
        assert gone not in html, gone
    assert '<b>Search again with the results:</b>' in html
    assert '<b>חפש שוב בעזרת התוצאות:</b>' in html
