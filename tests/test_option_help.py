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
    text = re.sub(r'</?bdi[^>]*>', '', fragment)   # an isolate inside a word or a label
    text = re.sub(r'<[^>]+>', ' ', text)
    return re.sub(r'\s+', ' ', html.unescape(text)).strip()


def _help_halves():
    src = _read('Help.html')
    start = src.index('<h2 id="intro">הקדמה')
    return {'en': src[:start], 'he': src[start:]}


# -- the table ----------------------------------------------------------------------------------

def test_the_table_has_the_options_of_the_page():
    assert [e.key for e in oh.ENTRIES] == [
        'search_tab_mode', 'variant_options', 'standard_syntax', 'responsa_options', 'regex',
        'search_method', 'match_width', 'passage_length', 'search_depth', 'search_mode',
        'chunk_size', 'max_frequency', 'min_chunks', 'paragraph_search', 'lab_mode']
    groups = (oh.SEARCH_TAB, oh.RESPONSA, oh.REGEX, oh.METHOD, oh.LETTER_LEVEL, oh.CHUNK)
    assert set().union(*groups) <= set(oh.BY_KEY)
    for e in oh.ENTRIES:
        assert e.anchor in {'search-modes', 'responsa', 'regex', 'search-method', 'letter-level-options',
                            'chunk-options', 'cross-paragraph', 'lab'}
        assert all(ln.app in (oh.BOTH, oh.DESKTOP, oh.WEB) for ln in e.lines), e.key


# The Composition / Parallels page's entries; the Search tab's are checked on their own below.
_SEARCH_TAB = set(oh.SEARCH_TAB) | set(oh.RESPONSA) | set(oh.REGEX)
# The regular-expression guide's labels are its signs, the same in both languages.
_SIGNS = {ln.label for ln in oh.entry('regex').lines if ln.label}
_PARALLELS = [e for e in oh.ENTRIES if e.key not in _SEARCH_TAB]


def test_the_hebrew_guide_keeps_its_signs_left_to_right():
    """In a right-to-left line \\b shows as b\\ and (?m) as (m?): each label of the guide, each
    pattern with a Latin letter or a backslash sign in it, and a bracket named on its own, stand
    between isolates (oh.ltr) in the Hebrew lines. A pattern of Hebrew letters (ש.ם) reads
    right to left with its line, as it is."""
    assert oh.SIGN_LINES == {ln for ln in oh.entry('regex').lines if ln.label}
    isolated = re.compile(f'{oh.LRI}[^{oh.LRI}{oh.PDI}]*{oh.PDI}')
    for ln in oh.entry('regex').lines:
        he = _he(ln.text)
        outside = isolated.sub(' ', he)
        assert oh.LRI not in outside and oh.PDI not in outside, he
        assert not re.search(r'\\\S|\(\?|(^|\s)[\[\]](\s|$)', outside), he
        if ln.label:
            assert oh.shown_label(ln, _he) == oh.ltr(_he(ln.label)), ln.label
    assert oh.shown_label(oh.entry('search_tab_mode').lines[0], _he) == _he(
        oh.entry('search_tab_mode').lines[0].label), 'a word label is left as it is'


def test_each_surface_shows_the_signs_between_isolates():
    """The web popup's line and the web Help's Markdown take the label as shown_label gives it,
    in a code box with no colon after it, which would read as part of the sign (the desktop
    popup and Help.html are checked elsewhere). A word label keeps its bold and its colon."""
    from web.components import option_help as woh
    line = next(ln for ln in oh.entry('regex').lines if ln.label == '\\b')
    shown = woh._line_html(line)
    assert shown.startswith('<code style="') and '>' + oh.ltr('\\b') + '</code> ' in shown
    assert '<b>' not in shown and oh.PDI + ':' not in shown, shown
    md = oh.help_markdown(oh.REGEX, oh.WEB, lambda s: s)
    assert f'    - `{oh.LRI}\\b{oh.PDI}` A word edge' in md, md   # a code span: read as written
    assert oh.PDI + '`:' not in md and '**' + oh.LRI not in md, md
    variants = next(ln for ln in oh.entry('responsa_options').lines if ln.label == 'Variants')
    assert woh._line_html(variants).startswith('<b>') and ':</b> ' in woh._line_html(variants)
    md = oh.help_markdown(oh.RESPONSA, oh.WEB, lambda s: s)
    assert '    - `*` Any string' in md and '**\\*:**' not in md, "Standard's * boxed as it is"
    star = next(ln for ln in oh.entry('standard_syntax').lines if ln.label == '*')
    assert woh._line_html(star).startswith('<code style="') and '>*</code> ' in woh._line_html(star)
    # Standard's signs are read with their Hebrew (#מילה), so not kept left to right.
    assert not any(oh.LRI in oh.shown_label(ln, str) for ln in oh.entry('standard_syntax').lines)


def test_the_web_help_boxes_its_code():
    """The web Help's code (the guide's signs among it) stands in a grey box, as Help.html's
    does: every Markdown block of the page carries the class the box's rule is under."""
    assert ".classes('help-md')" in _read('web/pages/help.py').split('def _md(')[1].split('\ndef ')[0]
    css = _read('web/static/common.css')
    rule = css.split('.help-md code {')[1].split('}')[0]
    assert 'background:' in rule and 'border-radius:' in rule, rule


def test_every_string_has_real_hebrew():
    for s in sorted(oh.strings()):
        assert s in TRANSLATIONS, f'no Hebrew for {s!r}'
        if s in _SIGNS or not re.search(r'[^\W\d_]', s):   # a sign ("*", "\\b") is the same in both
            assert TRANSLATIONS[s] == s, s
            continue
        assert _HEBREW.search(TRANSLATIONS[s]), f'the "Hebrew" of {s!r} has no Hebrew letters'
        assert s.count('{name}') == TRANSLATIONS[s].count('{name}'), s


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_no_figures_but_the_two_rules(lang):
    tr = (lambda s: s) if lang == 'en' else _he
    for e in oh.ENTRIES:
        if e.key == 'regex':   # its examples are patterns: {3,5}, \\1
            continue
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
    src = _read('genizah_app.py') + _read('desktop/regex_switch.py')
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
    'responsa': ('Advanced (&)', 'Advanced'),
    'Title': ('Title ($)', 'Title'),
    'Catalog': ('Catalog (%)', 'Catalog'), 'Shelfmark': ('Shelfmark (#)', 'Shelfmark'),
    'pgp_tags': ('PGP Tags', 'PGP Tags'),
}


def test_the_search_mode_lines_name_the_modes_both_lists_have():
    from desktop.catalog_search import COMBO_ROWS, MODE_VALUES
    e = oh.entry('search_tab_mode')
    assert {ln.value: ln.label for ln in e.lines if ln.value is not None} == {
        v: label for v, (label, _name) in _SEARCH_LABELS.items()}
    # The desktop names each row by index: one value a row, the website's.
    # Regex's row and Fuzzy's are hidden (chosen in Advanced's row and Variants'): their "?" is
    # Advanced's and Variants'.
    assert len(MODE_VALUES) == len(COMBO_ROWS)
    assert set(MODE_VALUES) == set(e.values()) | {'Regex', 'fuzzy'}
    assert oh.DESCRIBED_AS == {'Regex': 'responsa', 'fuzzy': 'variants'}
    app = _read('genizah_app.py')
    assert ('addItems([tr("Exact (=)"), tr("Variants (?)"), tr("Advanced (&)"), tr(FUZZY_CHOICE), '
            'tr(REGEX_CHOICE), tr("Title ($)"), tr("Shelfmark (#)"), tr("PGP Tags")])') in app
    assert 'addItem(tr("Catalog") + " (%)")' in app
    # The website: each value is an item, labelled with the mode's name and its sign; the
    # hidden levels read as Variants.
    web = _read('web/pages/search_variant_choice.py')
    for snippet in ("'exact': tr('Exact') + ' (=)'", "variants = tr('Variants') + ' (?)'",
                    "'variants': variants}", "options.update(variants_extended=variants, variants_maximum=variants)",
                    "'responsa': tr('Advanced') + ' (&)'", "{'fuzzy': tr(oh.FUZZY_CHOICE),",
                    "'Regex': tr(oh.REGEX_CHOICE)", "{'Shelfmark': tr('Shelfmark') + ' (#)'",
                    "'Title': tr('Title') + ' ($)'", "'pgp_tags': tr('PGP Tags')"):
        assert snippet in web, snippet
    assert "tr('Catalog') + ' (%)' if _catalog_served else ''" in _read('web/pages/search.py')
    # ...so the popup's label reads in Hebrew as the website's item does.
    for label, name in _SEARCH_LABELS.values():
        assert _he(label) == _he(name) + label[len(name):], label


def test_both_apps_wire_the_search_mode_help():
    app = _read('genizah_app.py')
    assert "self.mode_box = _oh.wrap(self.mode_combo, 'search_tab_mode', self.open_help_center)" in app
    assert 'self.mode_combo.setItemData(_index, MODE_VALUES[_index])' in app
    # The old item "tooltips" set the item's DATA (never shown) and would hide the value.
    assert 'self.mode_combo.setItemData(0, tr("Exact match"))' not in app
    web = _read('web/pages/search.py')
    assert re.search(r"option_help\.for_select\(mode_select, 'search_tab_mode',\s*"
                     r"aliases=option_help\.VARIANT_LEVELS\)", web)


def test_a_popup_describes_only_the_choices_its_list_offers_in_its_order():
    e = oh.entry('search_tab_mode')
    from web.pages.search_variant_choice import mode_options
    web_order = list(mode_options(False))
    assert web_order == ['exact', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy',
                         'responsa', 'Regex', 'Title', 'Shelfmark', 'pgp_tags']
    lines = e.lines_for(oh.WEB, web_order)
    assert [ln.value for ln in lines if ln.value is not None] == [
        'exact', 'variants', 'responsa', 'Title', 'Shelfmark', 'pgp_tags'], (
        'no Catalog, list order; the hidden levels, Fuzzy and Regex are not described')
    assert list(mode_options(True, 'Catalog (%)')) == [
        'exact', 'variants', 'fuzzy', 'responsa', 'Regex', 'Title', 'Catalog', 'Shelfmark',
        'pgp_tags'], 'with the slider, one Variants choice; Catalog after Title'
    assert lines[-1].value is None and lines[-1].text.startswith('The sign in brackets')
    assert e.lines_for(oh.WEB) == e.lines, 'unfiltered without offered'


def test_the_web_variant_levels_are_the_one_variants_choice():
    from web.components import option_help as woh
    assert woh.VARIANT_LEVELS == {'variants_extended': 'variants', 'variants_maximum': 'variants',
                                  'fuzzy': 'variants'}
    assert set(woh.VARIANT_LEVELS.values()) <= set(oh.entry('search_tab_mode').values())


# -- the Search tab's Variants level and Responsa row ---------------------------------------------

def test_the_variant_level_lines_name_the_levels_both_apps_show():
    from shared.variants import variant_preset_of
    from web import variant_preferences
    e = oh.entry('variant_options')
    assert e.values() == ('basic', 'extended', 'maximum', 'fuzzy')
    from web.pages.search_variant_choice import ticked
    assert [ticked(m) for m in ('variants', 'variants_extended', 'fuzzy')] == ['basic', 'extended', 'fuzzy']
    assert ticked('variants', 150) == 'maximum' and ticked('fuzzy', 150) == 'fuzzy'
    # The tick is the level the controls show: the preset's, or the slider's.
    assert [variant_preset_of(n) for n in (30, 70, 150, 10, 300)] == [
        'basic', 'extended', 'maximum', 'basic', 'maximum']
    assert [variant_preferences.level_of(m) for m in variant_preferences.PRESET_PAIRS] == [
        'basic', 'extended', 'maximum']
    app = _read('genizah_app.py')
    for label in ('Basic', 'Extended', 'Maximum'):
        assert e.find(oh.DESKTOP, label).label == label
        assert f'self.btn_variant_{label.lower()} = browse_bars.flat(QPushButton(tr("{label}")))' in app
    # Both apps show x1-x3 as a "×" box with no visible name: one line for both. The web's
    # "Num Changes" heading is for screen readers only, so no line may be labelled with it.
    assert 'self.spin_max_changes.setPrefix("×")' in app
    web = _read('web/pages/search.py') + _read('web/pages/search_variant_choice.py')
    assert web.count("ui.select({1: '×1', 2: '×2', 3: '×3'}") == 2
    assert "h3(tr('Num Changes'), classes='text-sm font-medium search-field-label'" in web
    assert "ui.label(tr('Variant Level'))" in web
    assert e.find(oh.DESKTOP, 'The × box') is e.find(oh.WEB, 'The × box')
    with pytest.raises(KeyError):
        e.find(oh.WEB, 'Num Changes')


def test_the_mode_list_names_the_modes_advanced_took_the_place_of():
    """Under Advanced, on smaller lines of both apps' mode lists, one a line: the Responsa
    Project's style and Regex (both still in it), in both languages, so that their users find
    them."""
    from web.components import mode_list
    assert oh.advanced_caption(lambda s: s) == 'Responsa Project style /\nRegex'
    assert oh.advanced_caption(_he) == 'סגנון פרויקט השו"ת /\nביטוי רגולרי'
    slot = mode_list.option_slot(captions={"מתקדם (&)": 'סגנון פרויקט השו"ת /\nביטוי רגולרי'})
    assert ("<q-item-label caption v-if=\"props.opt.label === 'מתקדם (&)'\">"
            "סגנון פרויקט השו&quot;ת /<br>ביטוי רגולרי</q-item-label>") in slot, slot
    assert slot.index('{{ props.opt.label }}') < slot.index('caption')   # under the name
    assert 'caption' not in mode_list.option_slot()
    assert ("captions={mode_options['variants']: variants_caption(tr), _responsa_label: "
            "advanced_caption(tr)}") in _read('web/pages/search.py')
    assert oh.variants_caption(_he) == 'כולל מקורב (~)'
    # The hidden choices by position (NiceGUI's option value), and the line above Title.
    slot = mode_list.option_slot(hidden=[2, 4], divider_before='Title ($)')
    assert '!' + '[2, 4].includes(props.opt.value)' in slot
    assert "props.opt.label === 'Title ($)' ? '" + mode_list.DIVIDER_STYLE in slot
    assert 'border-top' not in mode_list.option_slot()
    assert ("combo.set_caption(MODE_INDEX_RESPONSA, oh.advanced_caption(tr))"
            in _read('desktop/regex_switch.py'))


def test_the_responsa_lines_name_the_switches_each_app_shows():
    e, standard = oh.entry('responsa_options'), oh.entry('standard_syntax')
    app, web = _read('genizah_app.py'), _read('web/pages/search_advanced_row.py')
    # Standard and Regex open the row, each with a "?" of its own: neither is one of the
    # switches' lines.
    desktop = _read('desktop/regex_switch.py')
    assert 'QRadioButton(tr(oh.STANDARD_CHOICE))' in desktop and 'QRadioButton(tr("Regex"))' in desktop
    assert ("ui.radio({'responsa': tr(oh.STANDARD_CHOICE)}" in web
            and "ui.radio({'Regex': tr('Regex')}" in web)
    # Standard names the Responsa Project, so that its users know the syntax (both languages).
    assert 'Responsa Project' in oh.STANDARD_CHOICE and 'פרויקט השו"ת' in _he(oh.STANDARD_CHOICE)
    for entry in (e, standard):
        assert not any('Regex' in (ln.label or '') or 'regular expression' in ln.text
                       for ln in entry.lines), entry.key
    assert [ln.label for ln in e.lines] == ['Variants', 'Judeo-Arabic', 'Flex Spacing',
                                            'Bidirectional', 'Bidirectional Gap']
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional'):
        assert f'QCheckBox(tr("{label}"))' in app, label
        assert e.find(oh.DESKTOP, label).label == label
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional Gap'):
        assert f"ui.checkbox(tr('{label}'))" in web, label
        assert e.find(oh.WEB, label).label == label
    # Standard's Tabular Search line names the button beside the mode list (both apps' only one).
    assert standard.lines[-1].label == 'Tabular Search'
    assert ('QPushButton(tr("Tabular Search"))' in _read('desktop/search_row1.py')
            and "ui.button(tr('Tabular Search')" in _read('web/pages/search.py'))
    # The two apps name the order switch differently; the line is the same.
    assert e.find(oh.DESKTOP, 'Bidirectional').text == e.find(oh.WEB, 'Bidirectional Gap').text
    # Every sign has its own line in Standard's "?" (there is no legend of them), labelled with
    # the sign, in both languages; the line's example uses the sign as the label places it.
    labels = {ln.label: ln for ln in standard.lines}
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
        assert '<code>*</code>' in out and 'כ*נים' in out and '<em>' not in out


def test_both_apps_wire_the_responsa_and_variant_help():
    app = _read('genizah_app.py')
    # The Advanced row's "?" wraps with its last switch (a FlowWidget row: never alone on a line).
    assert "flow_group(self.chk_bidirectional, _oh.help_button('responsa_options', self.open_help_center)" in app
    assert ('variant_layout.addWidget(_oh.variant_level_button(self.open_help_center, '
            'self._get_current_variant_pairs_count))') in app
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional'):
        assert f"setToolTip(_oh.line('responsa_options', '{label}'))" in app, label
    for match in ('Basic', 'Extended', 'Maximum', 'The × box'):
        assert f"setToolTip(_oh.line('variant_options', '{match}'))" in app, match
    web, row = _read('web/pages/search.py'), _read('web/pages/search_advanced_row.py')
    assert "option_help.button('responsa_options')" in row and "option_help.button('regex')" in row
    assert "option_help.button('standard_syntax')" in row
    levels = _read('web/pages/search_variant_choice.py')
    assert "option_help.button('variant_options', lambda: ticked(select.value))" in levels
    assert web.count("option_help.button('variant_options',") == 1, 'the slider row'
    assert "self.fuzzy.tooltip(option_help.line('variant_options', 'Fuzzy'))" in levels
    # The Advanced row's switches take their tooltips in one loop, by their labels.
    assert "switch.tooltip(option_help.line('responsa_options', label))" in row
    # Standard's and Regex's tooltips are their "?"'s leads (desktop: option_help.wrap's describe).
    assert "self.standard.props('inline dense').tooltip(option_help.lead('standard_syntax'))" in row
    assert "self.regex.props('inline dense').tooltip(option_help.lead('regex'))" in row
    choice = _read('desktop/regex_switch.py')
    assert "_oh.wrap(self.standard, 'standard_syntax', open_help)" in choice
    assert "_oh.wrap(self.regex, 'regex', open_help)" in choice
    for label in ('Variants', 'Judeo-Arabic', 'Flex Spacing', 'Bidirectional Gap'):
        assert f"ui.checkbox(tr('{label}'))" in row and f"'{label}'" in row.split('zip(')[1], label
    # On the select itself: a ui.tooltip() after it belongs to the column (or the slider row)
    # and shows over the "?" menu beside it.
    assert web.count("max_changes_select.tooltip(option_help.line('variant_options', 'The × box'))") == 1
    assert "self.changes.tooltip(option_help.line('variant_options', 'The × box'))" in levels
    assert "ui.tooltip(option_help.line('variant_options'" not in web
    # The old tooltips stated figures ("30 pairs", "1-3") or said less than the line.
    for gone in ('Basic variants (30 pairs)', 'Letter changes per word at this level (1-3)',
                 'Include spelling variant pairs', 'Search for words in either order'):
        assert gone not in app and gone not in web, gone
    # No legend of the signs in either app: Standard's "?" lists them.
    assert "tr('Syntax:')" not in web and 'syntax_legend' not in app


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
            if ln in oh.BOXED_LINES:   # the sign in a code box, with no colon after it
                label = oh.shown_label(ln, tr)
                line = f'{label} {tr(ln.text)}'
                box = '<li><code>' + label.replace(oh.LRI, '&#x2066;').replace(oh.PDI, '&#x2069;')
                assert box + '</code> ' in half, f'{lang}: {e.key}: no code box for {ln.label!r}'
                assert f'{label}: ' not in text, f'{lang}: {e.key}: a colon after {ln.label!r}'
            else:
                line = f'{oh.shown_label(ln, tr)}: {tr(ln.text)}' if ln.label else tr(ln.text)
            assert line in text, f'{lang}: {e.key}: Help.html does not say {line!r}'
        for ln in e.lines:
            if ln.app == oh.WEB and ln.label:
                assert f'{oh.shown_label(ln, tr)}: {tr(ln.text)}' not in text, (
                    f'{lang}: {e.key}: a web-only line is in the desktop Help')


def test_the_web_help_renders_the_table_with_its_anchors():
    src = _read('web/pages/help.py')
    for anchor in ('search-modes', 'responsa', 'regex', 'search-method', 'letter-level-options',
                   'chunk-options', 'cross-paragraph', 'lab'):
        assert src.count(f'name="help-{anchor}"') == 2, f'help-{anchor}: once per language'
    calls = re.findall(r'option_help\.help_markdown\(([^)]*\))', src)
    assert len(calls) == 15, calls   # seven groups, two languages; the Search tab's in a helper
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
