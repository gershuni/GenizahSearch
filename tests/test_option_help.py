# -*- coding: utf-8 -*-
"""The "?" help of the search options says one thing everywhere (shared/option_help.py).

Both apps build their popup from the table, the web Help renders it, and Help.html is written
by hand, so this file checks Help.html word for word against the table, in both languages, and
fails naming the entry when one place is reworded alone. It also checks that every choice line
matches a choice the control really has, that each app wires every entry, and the rule that the
screen states no figures (2026-12-03): the only numbers are the two rules a user acts on,
"120 letters" and "50 or more".
"""
from __future__ import annotations

import html
import pathlib
import re

import pytest

from shared import option_help as oh
from shared.genizah_translations import TRANSLATIONS

ROOT = pathlib.Path(__file__).resolve().parents[1]
_HEBREW = re.compile(r'[֐-׿]')
_ALLOWED_NUMBERS = {'120', '50'}


def _read(rel):
    return (ROOT / rel).read_text(encoding='utf-8')


def _he(s):
    return TRANSLATIONS[s]


def _plain(fragment):
    """Visible text of an HTML fragment: tags dropped, entities decoded, spaces collapsed."""
    text = re.sub(r'<[^>]+>', ' ', fragment)
    return re.sub(r'\s+', ' ', html.unescape(text)).strip()


def _help_halves():
    src = _read('Help.html')
    start = src.index('<h2 id="intro">הקדמה')
    return {'en': src[:start], 'he': src[start:]}


# -- the table ----------------------------------------------------------------------------------

def test_the_table_has_the_options_of_the_page():
    assert [e.key for e in oh.ENTRIES] == [
        'search_tab_mode', 'variant_options', 'responsa_options',
        'search_method', 'match_width', 'passage_length', 'search_depth', 'search_mode',
        'chunk_size', 'max_frequency', 'min_chunks', 'paragraph_search', 'lab_mode']
    groups = (oh.SEARCH_TAB, oh.RESPONSA, oh.METHOD, oh.LETTER_LEVEL, oh.CHUNK)
    assert set().union(*groups) <= set(oh.BY_KEY)
    for e in oh.ENTRIES:
        assert e.anchor in {'search-modes', 'responsa', 'search-method', 'letter-level-options',
                            'chunk-options', 'cross-paragraph', 'lab'}
        assert all(ln.app in (oh.BOTH, oh.DESKTOP, oh.WEB) for ln in e.lines), e.key


# The Composition / Parallels page's entries; the Search tab's are checked on their own below.
_SEARCH_TAB = set(oh.SEARCH_TAB) | set(oh.RESPONSA)
_PARALLELS = [e for e in oh.ENTRIES if e.key not in _SEARCH_TAB]


def test_every_string_has_real_hebrew():
    for s in sorted(oh.strings()):
        assert s in TRANSLATIONS, f'no Hebrew for {s!r}'
        if not re.search(r'[^\W\d_]', s):   # a sign alone ("*") is the same in both languages
            assert TRANSLATIONS[s] == s, s
            continue
        assert _HEBREW.search(TRANSLATIONS[s]), f'the "Hebrew" of {s!r} has no Hebrew letters'
        assert s.count('{name}') == TRANSLATIONS[s].count('{name}'), s


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_no_figures_but_the_two_rules(lang):
    tr = (lambda s: s) if lang == 'en' else _he
    for e in oh.ENTRIES:
        for text in [e.lead] + [ln.text for ln in e.lines]:
            numbers = set(re.findall(r'\d[\d,.]*\d|\d', tr(text)))
            assert numbers <= _ALLOWED_NUMBERS, (
                f'{e.key}: {sorted(numbers - _ALLOWED_NUMBERS)} in {tr(text)!r}; figures belong in '
                'the spec and the changelog')


def test_the_freeze_warning_and_the_rare_phrases_claim_are_gone():
    lab = ' '.join([oh.entry('lab_mode').lead] + [ln.text for ln in oh.entry('lab_mode').lines])
    assert 'freeze' not in lab.lower() and 'rare phrase' not in lab.lower()
    for rel in ('genizah_app.py', 'web/pages/parallels.py', 'Help.html', 'web/pages/help.py'):
        src = _read(rel)
        assert 'Can freeze the program' not in src, rel
        assert 'rare phrases' not in src, rel


# -- the controls -------------------------------------------------------------------------------

def _pairs_in(src, value, label):
    v, lbl = re.escape(repr(value)[1:-1]), re.escape(label)
    return (re.search(rf'''['"]{v}['"]\s*[:,]\s*tr\(\s*['"]{lbl}['"]\s*\)''', src)
            or re.search(rf'''tr\(\s*['"]{lbl}['"]\s*\)\s*,\s*['"]{v}['"]''', src))


@pytest.mark.parametrize('rel', ['genizah_app.py', 'web/pages/parallels.py'])
def test_every_choice_line_names_a_choice_the_control_has(rel):
    """A line under a label the control does not show, or for a value it does not have, is a
    line nobody can match to what is on the screen."""
    src = _read(rel)
    for e in _PARALLELS:
        for ln in e.lines:
            if ln.value is None:
                continue
            if rel == 'genizah_app.py' and e.key == 'search_mode':
                continue   # by position, below
            assert _pairs_in(src, ln.value, ln.label), (
                f'{rel}: {e.key} has no choice {ln.value!r} labelled {ln.label!r}')
    if rel == 'genizah_app.py':
        assert 'addItems([tr("Exact"), tr("Variants"), tr("Fuzzy")])' in src
        assert oh.entry('search_mode').values() == ('exact', 'variants', 'fuzzy')


def test_the_desktop_wires_every_entry():
    src = _read('genizah_app.py')
    for e in oh.ENTRIES:
        if e.key == 'variant_options':
            assert '_oh.variant_level_button(' in src
            continue
        assert re.search(rf"_oh\.wrap\([^\n]*'{e.key}'|\([^\n]*, '{e.key}'\)|_oh\.help_button\('{e.key}'",
                         src), e.key
    assert "_oh.wrap(_combo, _key, self.open_help_center, named=True)" in src
    for gone in ('setToolTip(tr("Search all text chunks', 'comp_mode_combo.setToolTip(',
                 'passage_width_combo.setToolTip(', 'passage_length_combo.setToolTip(',
                 'passage_depth_combo.setToolTip('):
        assert gone not in src, gone


def test_the_web_wires_every_entry():
    src = _read('web/pages/parallels.py')
    for e in _PARALLELS:
        assert re.search(rf"option_help\.\w+\(\s*[^\n]*'{e.key}'", src), e.key
    for name in ('passage_width', 'passage_length', 'passage_depth'):
        assert f'{name}.tooltip(' not in src, f'{name} has a long tooltip of its own again'
    assert 'recommended: 4-7' not in src


# -- the Search tab's mode list ------------------------------------------------------------------

_SEARCH_LABELS = {   # each choice's label, and the mode name both lists show before the sign
    'exact': ('Exact (=)', 'Exact'), 'variants': ('Variants (?)', 'Variants'),
    'responsa': ('Responsa (R)', 'Responsa'), 'fuzzy': ('Fuzzy (~)', 'Fuzzy'),
    'Regex': ('Regex (/)', 'Regex'), 'Title': ('Title ($)', 'Title'),
    'Catalog': ('Catalog (%)', 'Catalog'), 'Shelfmark': ('Shelfmark (#)', 'Shelfmark'),
    'pgp_tags': ('PGP Tags', 'PGP Tags'),
}


def test_the_search_mode_lines_name_the_modes_both_lists_have():
    from desktop.catalog_search import COMBO_ROWS, MODE_VALUES
    e = oh.entry('search_tab_mode')
    assert {ln.value: ln.label for ln in e.lines if ln.value is not None} == {
        v: label for v, (label, _name) in _SEARCH_LABELS.items()}
    # The desktop names each row by index: one value a row, the website's.
    assert len(MODE_VALUES) == len(COMBO_ROWS) and set(MODE_VALUES) == set(e.values())
    app = _read('genizah_app.py')
    assert ('addItems([tr("Exact (=)"), tr("Variants (?)"), tr("Responsa (R)"), tr("Fuzzy (~)"), '
            'tr("Regex (/)"), tr("Title ($)"), tr("Shelfmark (#)"), tr("PGP Tags")])') in app
    assert 'addItem(tr("Catalog") + " (%)")' in app
    # The website: each value is an item, labelled with the mode's name and its sign.
    web = _read('web/pages/search.py')
    for snippet in ("'exact': tr('Exact') + ' (=)'", "'variants': tr('Variants') + ' (?)'",
                    "_responsa_label = tr('Responsa') + ' (R)'", "'responsa': _responsa_label",
                    "'fuzzy': tr('Fuzzy') + ' (~)'", "'Regex': tr('Regex') + ' (/)'",
                    "'Shelfmark': tr('Shelfmark') + ' (#)'", "'Title': tr('Title') + ' ($)'",
                    "'pgp_tags': tr('PGP Tags')", "else tr('Catalog')) + ' (%)'"):
        assert snippet in web, snippet
    # ...so the popup's label reads in Hebrew as the website's item does.
    for label, name in _SEARCH_LABELS.values():
        assert _he(label) == _he(name) + label[len(name):], label


def test_both_apps_wire_the_search_mode_help():
    app = _read('genizah_app.py')
    assert "row1.addWidget(_oh.wrap(self.mode_combo, 'search_tab_mode', self.open_help_center))" in app
    assert 'self.mode_combo.setItemData(_index, MODE_VALUES[_index])' in app
    # The old item "tooltips" set the item's DATA (never shown) and would hide the value.
    assert 'self.mode_combo.setItemData(0, tr("Exact match"))' not in app
    web = _read('web/pages/search.py')
    assert re.search(r"option_help\.for_select\(mode_select, 'search_tab_mode',\s*"
                     r"aliases=option_help\.VARIANT_LEVELS,\s*tooltip=catalog_new_tip is None\)", web)
    assert "mode_select.tooltip(option_help.lead('search_tab_mode'))" in web


def test_a_popup_describes_only_the_choices_its_list_offers_in_its_order():
    e = oh.entry('search_tab_mode')
    web_order = ['exact', 'variants', 'responsa', 'fuzzy', 'Regex', 'Shelfmark', 'Title', 'pgp_tags']
    lines = e.lines_for(oh.WEB, web_order)
    assert [ln.value for ln in lines if ln.value is not None] == web_order, 'no Catalog, list order'
    assert lines[-1].value is None and lines[-1].text.startswith('The sign in brackets')
    assert e.lines_for(oh.WEB) == e.lines, 'unfiltered without offered'


def test_the_web_variant_levels_are_the_one_variants_choice():
    from web.components import option_help as woh
    assert woh.VARIANT_LEVELS == {'variants_extended': 'variants', 'variants_maximum': 'variants'}
    assert set(woh.VARIANT_LEVELS.values()) <= set(oh.entry('search_tab_mode').values())


# -- the Search tab's Variants level and Responsa row ---------------------------------------------

def test_the_variant_level_lines_name_the_levels_both_apps_show():
    from shared.variants import variant_preset_of
    from web import variant_preferences
    e = oh.entry('variant_options')
    assert e.values() == ('basic', 'extended', 'maximum')
    # The tick is the level the controls show: the preset's, or the slider's.
    assert [variant_preset_of(n) for n in (30, 70, 150, 10, 300)] == [
        'basic', 'extended', 'maximum', 'basic', 'maximum']
    assert [variant_preferences.level_of(m) for m in variant_preferences.PRESET_PAIRS] == [
        'basic', 'extended', 'maximum']
    app = _read('genizah_app.py')
    for label in ('Basic', 'Extended', 'Maximum'):
        assert e.find(oh.DESKTOP, label).label == label
        assert f'QPushButton("{"○◐●"[e.values().index(label.lower())]} " + tr("{label}"))' in app
    # Both apps show x1-x3 as a "×" box with no visible name: one line for both. The web's
    # "Num Changes" heading is for screen readers only, so no line may be labelled with it.
    assert 'self.spin_max_changes.setPrefix("×")' in app
    web = _read('web/pages/search.py')
    assert web.count("ui.select({1: '×1', 2: '×2', 3: '×3'}") == 2
    assert "h3(tr('Num Changes'), classes='text-sm font-medium search-field-label'" in web
    assert "ui.label(tr('Variant Level'))" in web
    assert e.find(oh.DESKTOP, 'The × box') is e.find(oh.WEB, 'The × box')
    with pytest.raises(KeyError):
        e.find(oh.WEB, 'Num Changes')


def test_the_responsa_lines_name_the_switches_each_app_shows():
    e = oh.entry('responsa_options')
    app, web = _read('genizah_app.py'), _read('web/pages/search.py')
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional'):
        assert f'QCheckBox(tr("{label}"))' in app, label
        assert e.find(oh.DESKTOP, label).label == label
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional Gap'):
        assert f"ui.checkbox(tr('{label}'))" in web, label
        assert e.find(oh.WEB, label).label == label
    # The Tabular Search line names the button beside the mode list (both apps' only one).
    assert ('QPushButton(tr("Tabular Search"))' in _read('desktop/search_row1.py')
            and "ui.button(tr('Tabular Search')" in web)
    # The two apps name the order switch differently; the line is the same.
    assert e.find(oh.DESKTOP, 'Bidirectional').text == e.find(oh.WEB, 'Bidirectional Gap').text
    # Every sign the row's legend shows has its own line, labelled with the sign, in both
    # languages; the line's example uses the sign as the label places it.
    labels = {ln.label: ln for ln in e.lines}
    for label, he, sign in (('#word', '#מילה', '#ש'), ('word#', 'מילה#', 'ם#'), ('%word', '%מילה', '%ש'),
                            ('*', '*', 'כ*נ'), ('(a/b)', '(א/ב)', None), ('-word', '-מילה', None),
                            ('|word / word|', '|מילה / מילה|', '|')):
        assert label in labels, label
        assert _he(label) == he, label
        if sign:
            assert sign in labels[label].text and sign in _he(labels[label].text), label
    # In English text a Hebrew example that opens with a sign needs a right-to-left mark before
    # it, or the sign shows on the wrong side; the Hebrew text needs none.
    rlm = chr(0x200F)
    for label in ('#word', '%word'):
        text = labels[label].text
        assert f'({rlm}{label[0]}ש' in text, label
        assert rlm not in _he(text), label
    assert sum(rlm in ln.text for e2 in oh.ENTRIES for ln in e2.lines) == 2
    # The web Help, in each language with the lookup it uses (the Hebrew one strict), renders
    # "*" as the sign, not as emphasis.
    import markdown2
    for tr in (str, TRANSLATIONS.__getitem__):
        out = markdown2.markdown(oh.help_markdown(oh.RESPONSA, oh.WEB, tr),
                                 extras=['fenced-code-blocks', 'tables', 'cuddled-lists'])
        assert '<strong>*:</strong>' in out and 'כ*נים' in out and '<em>' not in out


def test_both_apps_wire_the_responsa_and_variant_help():
    app = _read('genizah_app.py')
    assert "responsa_sub_layout.addWidget(_oh.help_button('responsa_options', self.open_help_center))" in app
    assert ('variant_layout.addWidget(_oh.variant_level_button(self.open_help_center, '
            'self._get_current_variant_pairs_count))') in app
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional'):
        assert f"setToolTip(_oh.line('responsa_options', '{label}'))" in app, label
    for match in ('Basic', 'Extended', 'Maximum', 'The × box'):
        assert f"setToolTip(_oh.line('variant_options', '{match}'))" in app, match
    web = _read('web/pages/search.py')
    assert "option_help.button('responsa_options')" in web
    assert web.count("option_help.button('variant_options',") == 2, 'the × box and the slider row'
    assert "with max_changes_select.add_slot('after'):" in web
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional Gap'):
        assert f".tooltip(option_help.line('responsa_options', '{label}'))" in web, label
    # On the select itself: a ui.tooltip() after it belongs to the column (or the slider row)
    # and shows over the "?" menu beside it.
    assert web.count("max_changes_select.tooltip(option_help.line('variant_options', 'The × box'))") == 2
    assert "ui.tooltip(option_help.line('variant_options'" not in web
    # The old tooltips stated figures ("30 pairs", "1-3") or said less than the line.
    for gone in ('Basic variants (30 pairs)', 'Letter changes per word at this level (1-3)',
                 'Include spelling variant pairs', 'Search for words in either order'):
        assert gone not in app and gone not in web, gone
    # The legend's own help icon would read as a second "?".
    assert not re.search(r"ui\.icon\('help_outline'\)[^\n]*\n\s*ui\.label\(tr\('Syntax:'\)\)", web)


# -- the Help pages -----------------------------------------------------------------------------

@pytest.mark.parametrize('lang', ['en', 'he'])
def test_help_html_says_what_the_popup_says(lang):
    """Help.html is hand-written; each desktop line of each entry must appear in it verbatim,
    under the entry's anchor."""
    half = _help_halves()[lang]
    tr = (lambda s: s) if lang == 'en' else _he
    text = _plain(half)
    for e in oh.ENTRIES:
        assert f'id="{e.anchor}"' in half, f'{lang}: no anchor {e.anchor!r}'
        head = f'{tr(e.name)}: {tr(e.lead)}'
        assert head in text, f'{lang}: {e.key}: Help.html does not say {head!r}'
        for ln in e.lines_for(oh.DESKTOP):
            line = f'{tr(ln.label)}: {tr(ln.text)}' if ln.label else tr(ln.text)
            assert line in text, f'{lang}: {e.key}: Help.html does not say {line!r}'
        for ln in e.lines:
            if ln.app == oh.WEB and ln.label:
                assert f'{tr(ln.label)}: {tr(ln.text)}' not in text, (
                    f'{lang}: {e.key}: a web-only line is in the desktop Help')


def test_the_web_help_renders_the_table_with_its_anchors():
    src = _read('web/pages/help.py')
    for anchor in ('search-modes', 'responsa', 'search-method', 'letter-level-options',
                   'chunk-options', 'cross-paragraph', 'lab'):
        assert src.count(f'name="help-{anchor}"') == 2, f'help-{anchor}: once per language'
    calls = re.findall(r'option_help\.help_markdown\(([^)]*\))', src)
    assert len(calls) == 13, calls   # six groups, two languages; the Search tab's in a helper
    assert len(re.findall(r'_md\(_search_modes_help\(', src)) == 2, 'once per language'
    assert src.count('option_help.help_markdown(option_help.RESPONSA,') == 2, 'once per language'
    for figure in ('six seconds', 'twenty', 'roughly double', '(2\\u20133)', 'rare phrases'):
        assert figure not in src, figure


def test_the_web_help_markdown_lists_each_line_once():
    md = oh.help_markdown(oh.LETTER_LEVEL, oh.WEB, str)
    assert md.startswith('- **Match width**: How far a manuscript')
    assert '    - **Very wide:** Damaged and reworked copies too' in md
    assert 'A deep search cannot be interrupted' not in md, 'a desktop-only line on the web'
    he = oh.help_markdown(('search_mode',), oh.WEB, _he)
    assert f"    - **{_he('Num Changes')}:** {_he('how many letters in a word may change.')}" in he


def test_the_web_search_modes_help_has_the_variant_level_and_every_mode(monkeypatch):
    from web.pages import help as web_help
    monkeypatch.setattr(web_help, '_catalog_served', lambda: False)
    md = web_help._search_modes_help(str)
    assert md.startswith('- **Search mode**:') and '\n- **Variant Level**: How widely' in md
    assert 'Catalog (%)' not in md, 'the mode list is filtered, Catalog not served'
    for level in ('Basic', 'Extended', 'Maximum'):
        assert f'    - **{level}:** ' in md, 'the level lines are not filtered by the mode list'
    assert '    - The × box: how many letters in each word may be swapped.' in md
    monkeypatch.setattr(web_help, '_catalog_served', lambda: True)
    assert '    - **Catalog (%):** ' in web_help._search_modes_help(str)
