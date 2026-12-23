"""The result filters' modes: exact phrase, all the words, any of the words (shared/title_filter.py).

A user asked to filter results by "תענית או תעניות או צום או צומות" in one go. The rule is
shared by the title box of the website's Filter Results panel and every text column of the desktop
Search table and Parallels Search tree; these tests pin the rule and each call site.
"""
from pathlib import Path

import pytest

from shared.title_filter import (ALL_WORDS, ANY_WORD, MODE_LABELS, PHRASE, TITLE_MODES,
                                 WORD_MODES_HINT, title_matches, title_mode, title_terms)

ROOT = Path(__file__).resolve().parents[1]


def test_phrase_is_the_old_filter_and_the_default():
    assert title_terms('צום גדליה, תענית') == ['צום גדליה, תענית']
    assert title_matches('הלכות צום גדליה', 'צום גדליה')
    assert not title_matches('גדליה צום', 'צום גדליה')
    # An old saved rule has no mode, an unknown one reads as the phrase.
    assert title_mode(None) == PHRASE and title_mode('bogus') == PHRASE


def test_word_modes_split_on_spaces():
    assert title_terms('תענית  תעניות צום צומות', ANY_WORD) == ['תענית', 'תעניות', 'צום', 'צומות']
    assert title_terms('סליחות תענית', ALL_WORDS) == ['סליחות', 'תענית']


def test_a_comma_makes_terms_of_several_words():
    assert title_terms('צום גדליה, תענית', ANY_WORD) == ['צום גדליה', 'תענית']
    assert title_terms(' , צום גדליה ,, ', ALL_WORDS) == ['צום גדליה']


def test_quotation_marks_group_nothing():
    # Hebrew titles hold them inside words: שו"ת is one word, not a phrase delimiter.
    assert title_terms('שו"ת רמב"ם', ANY_WORD) == ['שו"ת', 'רמב"ם']
    assert title_matches('שו"ת הגאונים', 'שו"ת תשובה', ANY_WORD)


def test_any_of_the_words():
    needle = 'תענית תעניות צום צומות'
    assert title_matches('מגילת תענית', needle, ANY_WORD)
    assert title_matches('סדר תעניות', needle, ANY_WORD)
    assert not title_matches('הלכות שבת', needle, ANY_WORD)
    # Each term is a substring: "תענית" does not find "תעניות".
    assert not title_matches('סדר תעניות', 'תענית', ANY_WORD)


def test_all_the_words():
    assert title_matches('סליחות לתענית ציבור', 'סליחות תענית', ALL_WORDS)
    assert not title_matches('סליחות לראש השנה', 'סליחות תענית', ALL_WORDS)
    assert title_matches('Laws of FASTING and prayer', 'prayer fast', ALL_WORDS)  # case-insensitive


def test_empty_and_missing():
    for mode in TITLE_MODES:
        assert title_matches('anything', '', mode)
        assert not title_matches(None, 'צום', mode)
    # Only commas: no term in a word mode; in the phrase, a comma is what it looks for.
    assert title_matches('anything', ' , ', ANY_WORD) and title_matches('anything', ' , ', ALL_WORDS)
    assert not title_matches('anything', ' , ', PHRASE) and title_matches('a, b', ' , ', PHRASE)


def test_hebrew_is_compared_as_typed():
    assert not title_matches('צום', 'צוֹם', ANY_WORD)
    assert title_matches('צוֹם גדליה', 'צוֹם', ANY_WORD)


def test_every_desktop_search_column_reads_the_mode():
    from desktop.result_view import DOMAIN, LIBRARY, ResultRules, SHELF, SNIPPET, TITLE, passes
    texts = {TITLE: 'סליחות לתענית', SHELF: 'T-S 12.123', LIBRARY: 'CUL', SNIPPET: 'אמר לו המקום',
             DOMAIN: 'Liturgy, Bible'}

    def text_of(_res, column):
        return texts[column]

    def shows(rule, column=TITLE):
        return passes({}, '1', ResultRules(column_filters={column: rule}), text_of)

    assert shows({'text': 'צום תענית', 'mode': ANY_WORD})
    assert not shows({'text': 'צום תענית', 'mode': ALL_WORDS})
    assert not shows({'text': 'צום תענית'})                       # no mode: the phrase
    assert not shows({'text': 'צום תענית', 'mode': ANY_WORD, 'exclude': True})
    for column, any_of, all_of in ((SHELF, 'ENA 2, T-S 12', '12.1 T-S'), (LIBRARY, 'JTS CUL', 'CUL'),
                                   (SNIPPET, 'ברוך המקום', 'המקום אמר'), (DOMAIN, 'Bible Letters', 'Bible Liturgy')):
        assert shows({'text': any_of, 'mode': ANY_WORD}, column), column
        assert not shows({'text': any_of, 'mode': ALL_WORDS}, column), column
        assert shows({'text': all_of, 'mode': ALL_WORDS}, column), column
        assert not shows({'text': any_of}, column), column                    # an old rule: the phrase


def test_every_desktop_parallels_column_reads_the_mode():
    from desktop.comp_view_filter import FilterHost, FilterState, eligible_pages, manuscript_passes
    host = FilterHost(
        ms_fields=lambda ms: {'title': ms['title'], 'library': 'BL', 'shelfmark': 'Or. 1080 J93'},
        sys_id=lambda ms: '', is_printed=lambda s: False, is_local=lambda ms: False,
        is_opted_out=lambda ms: False, domains=lambda s: [],
        page_texts=lambda p, ms: {'context': 'אמר לו', 'ms_context': 'והלך אל המקום', 'shelfmark': None})
    any_state = FilterState(column_rules={'title': {'text': 'תענית צום', 'mode': ANY_WORD}})
    assert manuscript_passes({'title': 'הלכות צום'}, any_state, host)
    assert not manuscript_passes({'title': 'הלכות שבת'}, any_state, host)

    def pages(column, text, mode):
        state = FilterState(column_rules={column: {'text': text, 'mode': mode}})
        return len(eligible_pages({'title': 'x', 'pages': [{'uid': '1'}]}, state, host))

    for column, any_of, all_of in (('library', 'CUL BL', 'BL'), ('shelfmark', 'ENA 2, Or. 1080', 'J93 Or.'),
                                   ('context', 'ברוך אמר', 'לו אמר'), ('ms_context', 'ברוך המקום', 'המקום והלך')):
        assert (pages(column, any_of, ANY_WORD), pages(column, any_of, ALL_WORDS),
                pages(column, any_of, PHRASE), pages(column, all_of, ALL_WORDS)) == (1, 0, 0, 1), column


@pytest.mark.gui
def test_desktop_dialog_offers_the_modes_for_every_column():
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QApplication
    from desktop.column_filter_dialog import ColumnFilterDialog
    _app = QApplication.instance() or QApplication(['pytest'])
    plain = ColumnFilterDialog(None, 'Shelfmark')
    assert set(plain.mode_buttons) == set(TITLE_MODES) and plain.get_mode() == PHRASE
    assert plain.hint_label.isHidden()
    dlg = ColumnFilterDialog(None, 'Title', current_text='צום', mode=ANY_WORD)
    assert set(dlg.mode_buttons) == set(TITLE_MODES) and dlg.get_mode() == ANY_WORD
    assert not dlg.hint_label.isHidden()
    dlg.mode_buttons[PHRASE].setChecked(True)
    assert dlg.get_mode() == PHRASE and dlg.hint_label.isHidden()
    # The hint is not cut where it wraps, whether the dialog opens with it or it comes later.
    plain.hint_label.setText('Words are separated by spaces ' * 5)
    plain.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    plain.show()
    plain.mode_buttons[ANY_WORD].setChecked(True)
    _app.processEvents()
    label = plain.hint_label
    assert label.heightForWidth(label.width()) > label.fontMetrics().height() * 1.5
    assert label.height() >= label.heightForWidth(label.width())


def test_desktop_rules_keep_their_mode():
    source = (ROOT / 'genizah_app.py').read_text(encoding='utf-8')
    assert source.count('"mode": dlg.get_mode()}') == 2
    assert source.count('mode=current.get("mode"),') == 2


def test_every_column_with_a_funnel_is_one_the_filters_read():
    """Parallels Search's Src had a funnel whose filter nothing read."""
    import ast
    tree = ast.parse((ROOT / 'genizah_app.py').read_text(encoding='utf-8'))

    def attrs(node):
        return {n.attr for n in ast.walk(node) if isinstance(n, ast.Attribute)}

    funnels = [attrs(k.value) for n in ast.walk(tree) if isinstance(n, ast.Call)
               and getattr(n.func, 'id', '') == 'CheckBoxHeader' for k in n.keywords if k.arg == 'filter_columns']
    methods = {n.name: n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
    search, parallels = funnels
    # Not text: the lists' star filter and the printed state open their own.
    assert search - {'COL_ACTIONS', 'COL_PRINTED'} == {
        'COL_LIBRARY', 'COL_SHELF', 'COL_TITLE', 'COL_SNIPPET', 'COL_DOMAIN'} <= attrs(methods['_result_rules'])
    assert parallels <= attrs(methods['_comp_filter_state'])
    for shown, method in ((search - {'COL_ACTIONS', 'COL_PRINTED'}, '_update_results_filter_indicators'),
                          (parallels, '_update_comp_filter_indicators')):
        assert shown <= attrs(methods[method])


def test_web_title_filter_reads_the_selector_and_texts_are_translated():
    from shared.genizah_translations import TRANSLATIONS
    source = (ROOT / 'web' / 'pages' / 'search.py').read_text(encoding='utf-8')
    assert 'title_matches(title, title_filter, title_box.mode)' in source
    # The mode sits inside the title box, and Enter in a filter box applies the filters.
    assert "filter_title = (title_box := TitleFilterBox(tr, tr('Filter by title'))).input" in source
    box = (ROOT / 'web' / 'components' / 'title_filter_box.py').read_text(encoding='utf-8')
    assert "with self.input.add_slot('append'):" in box
    assert "for _box in (filter_shelfmark, filter_title, filter_snippet):" in source
    assert "_box.on('keydown.enter', lambda: apply_filters())" in source
    for text in (*MODE_LABELS.values(), WORD_MODES_HINT):
        assert text in TRANSLATIONS
