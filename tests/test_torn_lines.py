# -*- coding: utf-8 -*-
"""The other piece of a torn leaf, from the words at the tear (shared/torn_lines.py)."""
from __future__ import annotations

import pytest

tantivy = pytest.importorskip('tantivy')

from shared.torn_lines import (  # noqa: E402
    MAX_PLACES, MAX_WORDS, _affixed, _leaf_backs, _Term, clean_places, finder, fit, limits_note, shown_lines, split_words,
)
from tests.responsa_fixture import build_main, make_engine, release  # noqa: E402

# One leaf, torn down the middle: the right piece's lines end where the left piece's begin.
RIGHT = 'ראובן שמעון\nלוי יהודה\nדן נפתלי\nגד אשר\nיששכר זבולון'
LEFT = 'כתב ספר תורה\nשלח מכתב ארוך\nקנה בית גדול\nמכר שדה קטן\nנתן מתנה יפה'
MANUSCRIPTS = {
    '990201': [('right', RIGHT), ('rightback', 'עמוד אחר לגמרי')],
    '990202': [('left', LEFT), ('leftback', 'סוף דבר\nהכל נשמע\nאת האלהים ירא')],
    '990203': [('ends', 'א ב ג ד ה כתב ספר\nא ב ג ד ה שלח מכתב\nא ב ג ד ה קנה בית')],     # the same words, at the ends
    '990204': [('far', 'כתב ספר תורה\nא א\nב ב\nג ג\nד ד\nה ה\nו ו\nז ז\nח ח\nט ט\nשלח מכתב ארוך')],
    '990205': [('after', 'ויהי אחרי הדברים\nוילך משם\nשורה\nשורה\nשורה\nשורה')],
    '990207': [('low1', 'שורה זרע\nשורה קצר שעורה\nשורה'), ('blank', 'שורה'), ('gap', 'שורה'),
               ('low2', 'שורה שורה זרע\nשורה שורה שורה קצר\nשורה')],
    '990210': [('holes', 'שורה\n]נר פתילה\n]שמן זית\nשורה\nיר[ ]נר פתילה דולק\nשורה'),
               ('nohole', 'נר פתילה\nשמן זית'), ('allhole', 'אבן[ שוהם\n]יהלום טוב\nבר[קת ]לש[ם')],
    '990209': [('twice', 'תאנה גפן'), ('twice', 'תאנה גפנ')],       # one page, read by two machines
    '990208': [('field', 'זרע חטה\nקצר שעורה')],
    '990212': [('recto1', 'שורה'), ('verso1', 'תפוח רימון'), ('recto2', 'אגוז שקד'), ('verso2', 'שורה תפוח רימון')],
    '990211': [('shalom', 'שורה\nוהכרם רחוק מאד\nשורה\nנטעו זיתיהם'), ('bare', 'הכר\nכרם שלי רחוק\nנטעו זית')],
    '990206': [('middle', 'שורה\nשורה\nשורה\nשורה\nשורה\nויהי אחרי הדברים\nוילך משם\nשורה\nשורה')],
}


@pytest.fixture(scope='module')
def eng(tmp_path_factory):
    root = tmp_path_factory.mktemp('torn')
    build_main(root, MANUSCRIPTS)
    engine = make_engine(root)
    display = engine.meta_mgr.get_display_data
    engine.meta_mgr.get_display_data = lambda header, source: {      # the page's number, as the real one has it
        **display(header, source), 'img': str(int(header.split('_P')[1][:3]))}
    yield engine
    release(engine)


def _place(side, line, words, back=False):
    return {'side': side, 'line': line, 'words': words, 'back': back}


def _found(eng, *places, **kw):
    return [row['uid'] for row in eng.search_torn_lines(list(places), **kw)]


def test_the_left_piece_begins_where_the_fragment_breaks_off(eng):
    """The words beside the tear open the left piece's lines; a page that ends its lines with them is second."""
    found = _found(eng, _place('left', 0, 'כתב ספר'), _place('left', 1, 'שלח מכתב'))
    assert found[0] == 'left' and 'ends' in found[1:]


def test_the_right_piece_ends_there(eng):
    found = _found(eng, _place('right', 0, 'כתב ספר'), _place('right', 1, 'שלח מכתב'))
    assert found[0] == 'ends'


def test_a_bracket_is_looked_for_as_typed(eng):
    """As in the regular search: ]word is a word after a hole; the words typed with it stand side by side."""
    typed = [_place('left', 3, ']נר פתילה'), _place('left', 4, ']שמן')]
    [row] = eng.search_torn_lines(typed)
    assert row['uid'] == 'holes'
    assert [line for line in row['torn']['lines'] if line and line[1]] == [
        [']נר פתילה', [[0, 9]]], [']שמן זית', [[0, 4]]]]
    # Typed without one, a word is found with and without.
    assert sorted(_found(eng, _place('left', 0, 'נר פתילה'), _place('left', 1, 'שמן'))) == ['holes', 'nohole']
    assert _found(eng, _place('left', 3, 'נר[ פתילה')) == _found(eng, _place('left', 3, ']פתילה')) == []
    assert _found(eng, _place('left', 3, ']נר דולק')) == []             # not side by side
    # With a | as well: the line begins, or ends, with it.
    assert _found(eng, _place('left', 0, '|]נר פתילה')) == _found(eng, _place('left', 0, ']נר פתילה|')) == ['holes']
    assert _found(eng, _place('left', 0, '|]נר פתילה דולק')) == []


def test_a_word_the_page_has_only_with_a_bracket(eng):
    """The index holds a word together with the brackets at its edges, and beside a tear many have one."""
    assert _found(eng, _place('left', 0, 'אבן'), _place('left', 1, 'יהלום')) == ['allhole']
    assert _found(eng, _place('left', 0, '|אבן'), _place('left', 1, '|יהלום')) == ['allhole']
    assert _found(eng, _place('left', 0, 'ברקת לשם')) == ['allhole']        # inside the word, and on both sides
    assert _found(eng, _place('left', 0, 'בר[קת')) == ['allhole'] and not _found(eng, _place('left', 0, 'ב[רקת'))


def test_how_typed_brackets_are_read():
    def typed(words):
        return clean_places([_place('left', 0, words)])[0].typed
    assert typed('אב גד') == () and typed(']אב גד') == typed('] אב גד') == typed('[ ]אב גד') == (']אב', '')
    assert typed('אב[ ]גד') == ('אב[', ']גד') and typed('אב גד [') == ('', 'גד[') and typed('א[ב]ג') == ('א[ב]ג',)
    assert clean_places([_place('left', 0, '|]אב')])[0][4:7] == (True, False, (']אב',))


def test_every_reading_of_a_page_under_one_id(eng):
    """What Compare looks in for the reading the words were found in."""
    assert sorted(eng.get_page_readings('twice')) == ['תאנה גפן', 'תאנה גפנ']
    assert eng.get_page_readings('field') == ['זרע חטה\nקצר שעורה'] and eng.get_page_readings('none') == []


def test_a_line_or_two_off_does_no_harm(eng):
    """The transcription's lines are not always the leaf's."""
    assert _found(eng, _place('left', 0, 'כתב'), _place('left', 3, 'שלח'))[0] == 'left'


def test_lines_far_apart_are_not_one_tear(eng):
    assert 'far' not in _found(eng, _place('left', 0, 'כתב'), _place('left', 1, 'שלח'))


def test_two_places_are_enough_and_more_come_first(eng):
    rows = eng.search_torn_lines([_place('left', 0, 'כתב'), _place('left', 1, 'שלח'), _place('left', 2, 'אין־כזה')])
    assert rows[0]['uid'] == 'left'
    assert (rows[0]['torn']['places'], rows[0]['torn']['of'], rows[0]['torn']['sides']) == (2, 3, ['left'])
    assert _found(eng, _place('left', 0, 'כתב'), _place('left', 1, 'אינו')) == []      # one of two is not


def test_what_comes_below_opens_a_page(eng):
    """The piece below, or the page after: a page that opens with the words before one that has them further on."""
    assert _found(eng, _place('below', 9, 'ויהי אחרי'), _place('below', 10, 'וילך משם')) == ['after', 'middle']


def test_a_tear_along_a_side_and_a_corner_is_one_piece(eng):
    rows = eng.search_torn_lines([_place('left', 3, 'מכר שדה'), _place('below', 4, 'נתן מתנה')])
    assert rows[0]['uid'] == 'left' and rows[0]['torn']['sides'] == ['left', 'below']


def test_both_sides_of_the_leaf_are_one_result(eng):
    rows = eng.search_torn_lines([_place('left', 0, 'כתב ספר'), _place('left', 1, 'שלח מכתב'),
                                  _place('right', 0, 'סוף דבר', back=True), _place('right', 1, 'הכל נשמע', back=True)])
    assert [r['uid'] for r in rows].count('leftback') == 0
    assert rows[0]['uid'] == 'left' and rows[0]['torn']['places'] == 4 and not rows[0]['torn']['back']


def test_the_leafs_own_back_comes_before_the_next_leafs(eng):
    """The third image is a recto: its back is the fourth, though the second has the words too."""
    places = [_place('left', 0, 'אגוז שקד'), _place('right', 0, 'תפוח רימון', back=True)]
    rows = [(row['uid'], row['torn']['places']) for row in eng.search_torn_lines(places)]
    assert rows == [('recto2', 2), ('verso1', 1)]       # and none comes twice
    front, back = (False, 'x', 3), (True, 'x', 2)
    assert _leaf_backs({front: 0, back: 0}) == {front: back, back: front}       # with its own back not found


def test_a_page_read_twice_is_one_result_by_its_better_reading(eng, monkeypatch):
    """The index can hold two machine readings of one page."""
    display = eng.meta_mgr.get_display_data
    monkeypatch.setattr(eng.meta_mgr, 'get_display_data', lambda header, source: {
        **display(header, source), **({'id': '990202'} if '990203' in header else {})})      # 'ends' as the same page
    rows = eng.search_torn_lines([_place('left', 0, 'כתב ספר'), _place('left', 1, 'שלח מכתב')])
    assert [r['uid'] for r in rows if r['display']['id'] == '990202'] == ['left']


def test_the_fragment_itself_is_left_out(eng):
    places = [_place('left', 0, 'כתב'), _place('left', 1, 'שלח')]
    assert 'left' not in _found(eng, *places, exclude_sys_id='990202')


def test_the_look_alikes_that_fit_come_too_however_low(eng, monkeypatch):
    """One page is read and one kept: 'far' has the words, but far apart. As a fragment that looks alike it is
    read and comes after the best; one without the words does not, and none comes twice."""
    from shared import torn_lines
    monkeypatch.setattr(torn_lines, 'PAGES_READ', 1)
    places = [_place('left', 0, 'כתב ספר'), _place('left', 1, 'שלח מכתב')]
    best = _found(eng, *places, max_rows=1)
    assert len(best) == 1 and best != ['ends']
    assert _found(eng, *places, max_rows=1, also=['990203', '990205']) == best + ['ends']
    monkeypatch.setattr(torn_lines, 'PAGES_READ', 4000)
    assert _found(eng, *places, max_rows=1, also=['990203', '990202']) == ['left', 'ends']
    assert _found(eng, *places, also=['990203', '990202']) == _found(eng, *places)


def test_only_the_manuscripts_asked_for_are_searched(eng, monkeypatch):
    """All their pages, whatever is on the others: with one page read, theirs is not crowded out."""
    from shared import torn_lines
    places = [_place('left', 0, 'כתב ספר'), _place('left', 1, 'שלח מכתב')]
    told = []
    assert _found(eng, *places, restrict_sys_ids={'990203', '990205'},
                  progress_callback=lambda *a: told.append(a)) == ['ends']
    assert told[-1] == (1, 1)                                           # and no other page is read
    monkeypatch.setattr(torn_lines, 'PAGES_READ', 1)
    assert _found(eng, *places, restrict_sys_ids={'990203'}, also=['990202']) == ['ends']
    assert _found(eng, *places, restrict_sys_ids={'990205'}) == []


def test_a_look_alike_with_many_pages_brings_its_best(eng):
    """Two pages of one manuscript fit below the first row: one comes back."""
    places = [_place('left', 0, 'זרע חטה'), _place('left', 1, 'קצר שעורה')]
    assert _found(eng, *places) == ['field', 'low1', 'low2']
    assert _found(eng, *places, max_rows=1, also=['990207']) == ['field', 'low1']


def test_the_fragment_itself_is_left_out_though_it_looks_alike(eng):
    places = [_place('left', 0, 'כתב'), _place('left', 1, 'שלח')]
    assert 'left' not in _found(eng, *places, exclude_sys_id='990202', also=['990202'])


def test_the_only_place_needs_its_words(eng):
    assert _found(eng, _place('left', 0, 'קנה בית'))[0] == 'left'
    assert _found(eng, _place('left', 0, 'קנה ארמון')) == []


def test_nothing_typed_finds_nothing(eng):
    assert eng.search_torn_lines([]) == [] == eng.search_torn_lines([_place('left', 0, ' [ ] ')])


def test_progress_and_a_stop_keep_what_was_found(eng):
    told = []
    _found(eng, _place('left', 0, 'כתב'), _place('left', 1, 'שלח'), progress_callback=lambda *a: told.append(a))
    assert told[0][0] == 0 and told[-1][0] == told[-1][1] > 0

    def _stop(now, _all):
        raise InterruptedError
    assert _found(eng, _place('left', 0, 'כתב'), _place('left', 1, 'שלח'), progress_callback=_stop) == []


def test_the_first_results_are_handed_over_while_it_runs(eng, monkeypatch):
    from shared import torn_lines
    monkeypatch.setattr(torn_lines, 'PREVIEW_SECONDS', 0)
    early = []
    _found(eng, _place('left', 0, 'כתב'), _place('left', 1, 'שלח'), preview_callback=early.append)
    assert early and all('torn' in row for row in early[-1])


def test_a_marked_search_reads_the_index_for_all_its_words(eng):
    """|words: only a page whose line begins with them, the letter among them; two lines, only in their order."""
    assert _found(eng, _place('left', 0, '|כתב ספר'), _place('left', 1, '|שלח')) == ['left']     # not 'ends'
    assert _found(eng, _place('left', 0, '|שלח מכתב'), _place('left', 1, '|כתב ספר')) == []
    assert _found(eng, _place('left', 0, '|א ב')) == ['ends'] and _found(eng, _place('left', 0, 'ה כתב ספר|')) == ['ends']
    assert _found(eng, _place('left', 0, '|ב כתב')) == []


def test_the_pages_whose_lines_begin_so_are_read_first(eng, monkeypatch):
    """When more pages have the words than are read, those the index knows to have them in place go first."""
    from shared import torn_lines
    monkeypatch.setattr(torn_lines, 'PAGES_READ', 1)
    assert _found(eng, _place('left', 0, '|כתב ספר'), _place('left', 1, '|שלח מכתב')) == ['left']
    assert _found(eng, _place('left', 0, 'כתב ספר|'), _place('left', 1, 'שלח מכתב|')) == ['ends']



def test_the_pages_first_line_puts_the_words_at_their_height(eng):
    """The fragment has the page's first line: the words are as far from the top of the other piece."""
    words = _place('left', 0, 'ויהי אחרי')
    assert sorted(_found(eng, words)) == ['after', 'middle']
    assert _found(eng, {**words, 'from_top': 0}) == ['after'] and _found(eng, {**words, 'from_top': 5}) == ['middle']
    assert _found(eng, {**words, 'from_end': 8}) == ['after'] and _found(eng, {**words, 'from_end': 0}) == ['middle']


def test_a_prefix_or_a_suffix_where_allowed(eng):
    words = _place('left', 1, 'כרם רחוק'), _place('left', 3, 'נטעו')
    assert _found(eng, *words)[0] == 'bare'
    assert 'shalom' not in _found(eng, words[0]) and sorted(_found(eng, *words, prefixes=True)) == ['bare', 'shalom']
    alone = _place('left', 1, '|כרם רחוק')
    assert _found(eng, alone) == [] and _found(eng, alone, prefixes=True) == ['shalom']
    zayit = _place('left', 3, 'נטעו זית|')
    assert _found(eng, zayit) == ['bare'] and sorted(_found(eng, zayit, suffixes=True)) == ['bare', 'shalom']


def test_a_gap_where_allowed(eng):
    apart = _place('left', 1, '|כרם רחוק')
    assert _found(eng, apart) == [] and _found(eng, apart, gap=1) == ['bare']
    assert _found(eng, _place('left', 3, ']נר דולק')) == [] and _found(eng, _place('left', 3, ']נר דולק'), gap=1) == ['holes']


# ---- one page ----------------------------------------------------------------------------

def _terms(*words):
    return tuple(_Term(w, frozenset([w]), 5.0, 0.0) for w in words)


def _score(text, *places):
    found = fit(text, [(p, _terms(*p.words)) for p in clean_places(list(places))])
    return found.score if found else 0


def test_brackets_and_points_inside_a_word_are_looked_past():
    assert split_words('כת[ב] סֵפֶר "תו\'רה"') == ['כתב', 'ספר', 'תורה']
    assert _score('כת[ב\nשלח', _place('left', 0, 'כתב'), _place('left', 1, 'שלח'))


def test_a_few_lines_off_from_the_edge_and_no_more():
    """From the page's top or its end, give or take; with both known the nearer one decides."""
    def at(row, count=30, **far):
        [place] = clean_places([{**_place('left', 9, 'aa'), **far}])
        return place.at_height(row, count)
    assert at(29) and at(2, from_top=0) and not at(3, from_top=0)
    assert at(23, from_top=20) and at(16, from_top=20) and not at(25, from_top=20)      # the lines drift on the way
    assert at(26, from_end=0) and not at(25, from_end=0)
    assert at(1, from_top=1, from_end=12) and not at(20, from_top=1, from_end=12)
    assert at(27, from_top=12, from_end=2)
    assert clean_places([{**_place('left', 0, 'aa'), 'from_top': -1, 'from_end': 'x'}])[0].from_top is None


def test_the_page_before_is_a_page_of_its_own():
    """Above a page's first line stands the end of the page before: its words are not looked for with the others."""
    above = [{**_place('above', -2, 'aa'), 'from_end': 1}, {**_place('above', -1, 'bb'), 'from_end': 0}]
    beside = [{**_place('left', 0, 'cc'), 'from_top': 0}, {**_place('left', 1, 'dd'), 'from_top': 1}]
    places = (*above, *beside)
    assert _score('x\nx\nx\nx\nx\nx\naa\nbb', *places) and _score('cc\ndd\nx\nx\nx\nx', *places)
    assert not _score('aa\nbb\nx\nx\nx\nx\nx\nx', *places)
    assert not _score('x\nx\nbb\ncc', *places)         # one of each: two pages


def test_a_word_with_a_prefix_is_worth_less_than_as_typed():
    [place] = clean_places([_place('left', 0, 'כרם')])
    term = _Term('כרם', frozenset(['כרם', 'הכרם', 'כרמ']), 5.0, 2.0, '', frozenset(['הכרם']), 4.0)
    scores = [getattr(fit(line, [(place, (term,))]), 'score', 0) for line in ('כרם', 'הכרם', 'כרמ', 'כרמל')]
    assert scores == [5.0, 4.0, 2.0, 0]


def test_the_quick_look_misses_no_form():
    """Before a line is read word by word: every form with a prefix or a suffix passes it."""
    for word in ('שלום', 'שנה', 'ספר', 'כף'):
        forms = _affixed(word, True, True)
        look = finder([(None, (_Term(word, forms | {word}, 1.0, 0.0, '', forms, 1.0),))])
        assert len(forms) > 500 and all(look.search(form) for form in forms)
    assert _affixed('ב', True, True) == _affixed('שלום', False, False) == frozenset()


def test_the_nearer_the_tear_the_better():
    near, far = 'aa bb cc dd ee ff gg\nhh', 'bb cc dd ee ff gg aa\nhh'
    places = (_place('left', 0, 'aa'), _place('left', 1, 'hh'))
    assert _score(near, *places) > _score(far, *places) > 0


def test_a_mark_says_exactly_where_in_the_line_whatever_the_side():
    """|word is the first of its line and word| the last, not the second or the last but one."""
    place = _place('left', 0, 'aa|')
    assert _score('xx yy zz ww aa', place) and not _score('xx yy aa zz', place) and not _score('aa xx', place)
    place = _place('right', 0, '|aa')
    assert _score('[aa xx yy zz', place) and not _score('xx aa yy', place) and not _score('xx yy zz aa', place)
    whole = _place('left', 0, '|aa bb|')
    assert _score('aa bb', whole) and not _score('aa bb cc', whole) and not _score('cc aa bb', whole)


def test_beside_a_mark_every_word_counts_in_its_order():
    """The words of a marked line stand as typed, a single letter too, side by side."""
    place = _place('left', 0, '|a bb')
    assert _score('a bb cc', place)
    assert not any(_score(line, place) for line in ('bb cc', 'cc bb', 'bb a cc', 'a cc bb', 'cc a bb', 'aa bb'))
    place = _place('left', 0, 'bb a|')
    assert _score('cc bb a', place) and not _score('cc a bb', place) and not _score('cc bb', place)


def test_marked_lines_come_one_after_the_other():
    """The line written first comes first: not the same line, and not the other way round."""
    places = (_place('left', 13, '|aa'), _place('left', 14, '|bb'))
    assert _score('xx\naa cc\nbb dd', *places) and _score('aa cc\nxx\nbb dd', *places)
    assert not _score('bb dd\naa cc', *places) and not _score('aa bb', *places)
    beside = (_place('left', 0, '|aa'), _place('left', 1, 'bb'))        # one marked: the other keeps its side of it
    assert _score('aa cc\nbb dd', *beside) and not _score('aa bb', *beside)
    loose = (_place('left', 0, 'aa'), _place('left', 1, 'bb'))
    assert _score('bb dd\naa cc', *loose) and _score('aa bb', *loose)


def test_the_right_line_is_found_though_a_better_one_is_out_of_order():
    text = 'bb dd\naa cc\nxx\nbb dd'
    found = fit(text, [(p, _terms(*p.words)) for p in clean_places([_place('left', 0, '|aa'), _place('left', 1, '|bb')])])
    assert [row for row, _s, _e in found.marks] == [1, 3]


def test_a_letter_typed_beside_a_word_counts_beside_it():
    """Unmarked, a single letter is asked for by itself nowhere, but a line with it beside the word comes first."""
    def near(line):
        return fit(line, [(p, _terms('bb')) for p in clean_places([_place('left', 0, 'a bb')])])
    assert near('a bb cc').score > near('bb cc').score == near('bb a cc').score
    assert [line[s:e] for line in ['a bb cc'] for _r, s, e in near(line).marks] == ['a', 'bb']


def test_the_left_and_the_right_are_two_pieces():
    """No page is the missing left and the missing right at once."""
    assert _score('aa\nbb', _place('left', 0, 'aa'), _place('right', 1, 'bb')) == 0


def test_the_lines_shown_have_their_words_marked():
    text = 'start\n\nxx aa bb cc\n1\n2\n3\n4\ndd ee'
    found = fit(text, [(p, _terms(*p.words)) for p in clean_places(
        [_place('left', 0, 'aa bb'), _place('left', 6, 'dd')])])
    lines = shown_lines(text, found.marks)
    assert [None if x is None else x[0] for x in lines] == ['start', 'xx aa bb cc', None, 'dd ee']
    text, spans = lines[1]
    assert [text[a:b] for a, b in spans] == ['aa bb']


def test_a_long_line_is_cut_round_its_words():
    line = ' '.join(f'w{i}' for i in range(60))
    (text, ((a, b),)), = [x for x in shown_lines(line, ((0, line.index('w30'), line.index('w30') + 3),)) if x]
    assert text[a:b] == 'w30' and text.startswith('…') and text.endswith('…') and len(text) < 70


def test_what_is_left_out_of_the_search_is_said_and_nothing_else():
    def note(*typed):
        places = [_place('left', n, words) for n, words in enumerate(typed)]
        read = clean_places(places)
        whole = sum(len(p.words) for p in read) == sum(len(split_words(words)) for words in typed)
        return limits_note(places, lambda text: text), whole
    most = ' '.join(['aa'] * MAX_WORDS)
    words, places = (f'Only the first {MAX_WORDS} words of a box are searched.',
                     f'Only the first {MAX_PLACES} boxes are searched.')
    assert note() == note('aa') == note(f'|{most} ...') == note(*['aa'] * MAX_PLACES, '...') == ('', True)
    assert note('aa', f'{most} aa') == (words, False)
    assert note(*['aa'] * (MAX_PLACES + 1)) == (places, False)
    assert note(*[f'{most} aa'] * (MAX_PLACES + 1)) == (f'{words} {places}', False)


def test_unreadable_places_are_dropped():
    assert clean_places([None, 'x', {'side': 'up', 'words': 'a'}, {'side': 'left', 'line': 'x', 'words': 'a'},
                         {'side': 'left', 'line': 2, 'words': ''}]) == []
