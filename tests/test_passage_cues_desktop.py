# -*- coding: utf-8 -*-
"""Marked words in Composition Search (desktop/passage_cues_view.py): the view
filter's page-level rule, the score cell's mark, the Manuscript Viewer's
highlight, and where the window and the viewer call them.

The checkbox itself, on real widgets, is in tests/test_passage_cues_gui.py.
"""
from __future__ import annotations

import inspect
import re

from desktop import comp_view_filter as cvf
from desktop import passage_cues_view as pcv
from genizah_core import tr


def _page(sid, n, words=None):
    page = {'uid': f'{sid}-{n}', 'raw_header': f'{sid}_P{n}', 'source_ctx': '', 'text': ''}
    if words is not None:
        page['cue_hits'] = [{'cue': w, 'ms': f'a *{w}* b', 'src': f'c *{w}* d'} for w in words]
    return page


def _ms(sid, *pages):
    return {'type': 'manuscript', 'sys_id': sid, 'pages': list(pages)}


def _host():
    return cvf.FilterHost(
        ms_fields=lambda it: {}, sys_id=lambda it: it.get('sys_id', ''),
        is_printed=lambda sid: False, is_local=lambda it: False,
        is_opted_out=lambda it: False, domains=lambda sid: [],
        page_texts=lambda p, ms: {'context': p.get('source_ctx', ''), 'ms_context': p.get('text', ''),
                                  'shelfmark': None})


# -- the view filter -------------------------------------------------------------

def test_the_rule_keeps_the_pages_with_a_marked_word_and_drops_a_manuscript_without():
    with_word = _ms('a', _page('a', 1, []), _page('a', 2, ['קדשנו']))
    without = _ms('b', _page('b', 1, []), _page('b', 2))
    state = cvf.FilterState(cue_only=True)
    assert state.active()
    assert [p['uid'] for p in cvf.eligible_pages(with_word, state, _host())] == ['a-2']
    assert cvf.eligible_pages(without, state, _host()) == []
    off = cvf.FilterState()
    assert not off.active()
    assert len(cvf.eligible_pages(without, off, _host())) == 2


def test_the_rule_joins_the_other_page_rules():
    ms = _ms('a', dict(_page('a', 1, ['x']), source_ctx='keep'), dict(_page('a', 2, ['x']), source_ctx='no'),
             dict(_page('a', 3, []), source_ctx='keep'))
    state = cvf.FilterState(column_rules={'context': {'text': 'keep'}}, cue_only=True)
    assert [p['uid'] for p in cvf.eligible_pages(ms, state, _host())] == ['a-1']


# -- the score cell and its tooltip ------------------------------------------------

def test_the_score_cell_is_marked_for_a_page_or_a_manuscript_with_such_a_page(monkeypatch):
    drawn = []
    from desktop.widgets import icons
    monkeypatch.setattr(icons, 'icon', lambda name, colour=None: drawn.append((name, colour)) or name)
    assert pcv.score_icon(_page('a', 1, ['קדשנו'])) == 'sell'
    assert pcv.score_icon(_ms('a', _page('a', 1, []), _page('a', 2, ['x']))) == 'sell'
    assert drawn == [('sell', pcv.MARK_BLUE)] * 2
    assert pcv.score_icon(dict(_page('a', 1), has_boundary_matches=True, boundary_match_count=2)) == 'link'


def test_the_tooltip_names_each_word_once():
    ms = _ms('a', _page('a', 1, ['אחת', 'שתיים']), _page('a', 2, ['אחת']))
    assert pcv.words(ms) == ['אחת', 'שתיים']
    assert pcv.tooltip(ms) == tr('Marked word nearby: {words}').format(words='אחת, שתיים')
    assert pcv.tooltip(_page('a', 1, [])) == ''


# -- the Manuscript Viewer -------------------------------------------------------

def test_the_page_html_highlights_each_word_found_and_leaves_markup_alone():
    html = "<div dir='rtl'>ברוך <b style='color:red;'>אתה</b> קדשנו<br>קדשנו</div>"
    out = pcv.mark_html(html, 'קדשנו')
    assert out.count("<span style='") == 2 and "<b style='color:red;'>אתה</b>" in out
    assert pcv.mark_html(html, '') == html and pcv.mark_html(html, None) == html
    assert pcv.mark_html(html, 'b|style|div|br') == html, 'never inside a tag'
    assert pcv.mark_html(html, '<b') == html and pcv.mark_html(html, '(') == html


def test_the_source_pane_takes_the_marks_out_and_highlights_the_words_found():
    assert pcv.clean_text('ברוך *קדשנו* במצותיו') == 'ברוך קדשנו במצותיו'
    assert pcv.clean_text('a * b') == 'a * b'
    html = "<div dir='rtl'>ברוך קדשנו במצותיו</div>"
    out = pcv.source_html(html, [{'cue': 'קדשנו'}])
    assert "<span style='" in out and 'קדשנו</span>' in out
    assert pcv.source_html(html, []) == html and pcv.source_html(html, None) == html


# -- wiring --------------------------------------------------------------------

def test_the_desktop_letter_level_search_always_asks_for_marked_words():
    from desktop.passage_lifecycle import PassageSearchAdapter
    seen = {}

    class _Searcher:
        def search_composition_logic(self, *args, **kwargs):
            seen.update(kwargs)
            return {'main': []}

    adapter = object.__new__(PassageSearchAdapter)
    adapter.__class__ = type('A', (PassageSearchAdapter,), {
        '__slots__': (), '_call_in_lease': lambda self, call: call(_Searcher())})
    adapter.search_composition_logic('ברוך *קדשנו* במצותיו')
    assert seen['mark_cues'] is True
    adapter.search_composition_logic('ברוך *קדשנו* במצותיו', mark_cues=False)
    assert seen['mark_cues'] is False, 'a manuscript witness turns it off'


def test_the_window_wires_the_filter_the_mark_and_the_viewer():
    import genizah_app
    src = inspect.getsource(genizah_app.GenizahGUI)
    assert '_pcv.add_filter(self, passage_row)' in src
    assert 'cue_only=_pcv.only(self)' in src
    staged = src.index('passage_staged.absorb(self, result_obj)')
    assert src.index('_pcv.absorb(self, items, filtered_items)') - staged < 120
    assert re.search(r"if tip:\n\s+node\.setIcon\(0, _pcv\.score_icon\(item\)\)", src)   # only a row with something to say
    assert 'return _pcv.tooltip(item)' in inspect.getsource(genizah_app.GenizahGUI._get_boundary_tooltip)


def test_the_letter_level_options_switch_sets_the_text_box_placeholder():
    """The help on marking words is in the composition box's placeholder, and
    only while the letter-level options are shown."""
    import genizah_app
    from types import SimpleNamespace

    class _Box:
        text = None

        def setPlaceholderText(self, text):
            self.text = text

    win = SimpleNamespace(comp_text_area=_Box(), _set_witness_panel_visible=lambda _on: None)
    genizah_app.GenizahGUI._set_passage_options_visible(win, True)
    assert win.comp_text_area.text == pcv.placeholder(True)
    assert tr(pcv.HINT) in win.comp_text_area.text
    genizah_app.GenizahGUI._set_passage_options_visible(win, False)
    assert win.comp_text_area.text == pcv.placeholder(False) == tr('Paste source text...')

def test_the_viewer_entry_the_tree_opens_carries_the_words_found():
    """Double-click (on_comp_item_double_clicked) builds its entries with
    _comp_viewer_entry; the viewer's highlight and excerpts read these keys."""
    from types import SimpleNamespace
    import genizah_app
    gui = genizah_app.GenizahGUI
    win = SimpleNamespace(_COMP_CATEGORY_LABELS=gui._COMP_CATEGORY_LABELS,
                          _get_meta_for_header=lambda h: ('a', '1', 'shelf', 'title'),
                          _comp_item_is_local=lambda it: False,
                          _compound_viewer_fields=lambda ms: {})
    page = dict(_page('a', 1, ['קדשנו']), cue_pattern='קדשנו')
    group = SimpleNamespace(category=cvf.CATEGORY_MAIN, subgroup=None)
    entry = gui._comp_viewer_entry(win, group, _ms('a', page), page)
    assert entry['cue_hits'] == page['cue_hits'] and entry['cue_pattern'] == 'קדשנו'
    assert "self.comp_tree.itemDoubleClicked.connect(self.on_comp_item_double_clicked)" in (
        inspect.getsource(gui))


def test_the_viewer_highlights_the_words_and_cleans_the_composition():
    from desktop import result_dialog
    src = inspect.getsource(result_dialog.ResultDialog)
    assert "_pcv.mark_html(self._htmlify(ms_raw), data.get('cue_pattern'))" in src
    assert '_pcv.clean_text(parent.comp_text_area.toPlainText())' in src
    assert "_pcv.source_html(self._htmlify(source_text), data.get('cue_hits'))" in src


def test_every_string_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    from web.pages import parallels_cues
    for text in (pcv.FILTER_LABEL, pcv.HINT, 'Marked word nearby: {words}'):
        assert text in TRANSLATIONS
    assert (pcv.FILTER_LABEL, pcv.HINT) == (parallels_cues.FILTER_LABEL, parallels_cues.HINT), (
        'one wording on both apps')


def test_help_names_the_filter_by_its_label_on_both_apps():
    import os
    from shared.genizah_translations import TRANSLATIONS
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for rel, quote in (('Help.html', '"{}"'), (os.path.join('web', 'pages', 'help.py'), '**{}**')):
        with open(os.path.join(root, rel), encoding='utf-8') as f:
            text = f.read()
        for label in (pcv.FILTER_LABEL, TRANSLATIONS[pcv.FILTER_LABEL]):
            assert quote.format(label) in text, (rel, label)
