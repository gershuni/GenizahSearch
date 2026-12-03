# -*- coding: utf-8 -*-
"""Marked words in a letter-level search (shared/passage_cues.py): parsing
`*word*` out of a source text, finding a marked word beside a match, and the
searcher's `mark_cues` rows (shared/passage_parallels.py) and their fusion
(shared/passage_fusion.py::fuse).
"""
from __future__ import annotations

import os
import re
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.passage_builder import build_index  # noqa: E402
from shared.passage_cues import (  # noqa: E402
    CUE_RADIUS, MIN_CUE_LETTERS, Cue, cue_texts, find_cue_hits, has_cue_hit, merge_cue_hits,
    parse_cues,
)
from shared.passage_fusion import fuse, tag_rows  # noqa: E402
from shared.passage_index import open_index  # noqa: E402
from shared.passage_normalize import norm_stream, norm_stream_fast  # noqa: E402
from shared.passage_parallels import PassageSearcher  # noqa: E402
from shared.passage_policy import get_preset  # noqa: E402

# ---------------------------------------------------------------------------
# 1. Parsing.
# ---------------------------------------------------------------------------


def _texts(text):
    return [c.text for c in parse_cues(text)[1]]


def test_a_marked_word_leaves_the_text_and_keeps_its_place():
    text = 'ואת שני *השעירים* יקח מאת'
    clean, (cue,) = parse_cues(text)
    assert clean == 'ואת שני השעירים יקח מאת'
    assert cue.text == 'השעירים' and cue.stream == 'השעירימ'
    assert norm_stream(clean)[0][cue.q0:cue.q1] == cue.stream


def test_a_phrase_and_two_marks_on_one_line():
    text = 'אין *מחוצצי טבילה* כאן ו*לא* שם *השעירים*'
    # `ו*לא*`: the opening asterisk follows a letter, so the line is ambiguous.
    assert _texts(text) == []
    text = 'אין *מחוצצי טבילה* כאן ושם *השעירים*'
    clean, cues = parse_cues(text)
    assert [c.text for c in cues] == ['מחוצצי טבילה', 'השעירים']
    stream = norm_stream(clean)[0]
    assert [stream[c.q0:c.q1] for c in cues] == ['מחוצציטבילה', 'השעירימ']


def test_marks_on_several_lines_each_pair_on_its_own():
    text = 'שורה *ראשונה* כאן\nושורה *שנייה* כאן\n'
    clean, cues = parse_cues(text)
    assert clean == 'שורה ראשונה כאן\nושורה שנייה כאן\n'
    assert [c.text for c in cues] == ['ראשונה', 'שנייה']
    stream = norm_stream(clean)[0]
    assert [stream[c.q0:c.q1] for c in cues] == ['ראשונה', 'שנייה']


@pytest.mark.parametrize('text', [
    'אחת *שתיים שלוש',                 # unmatched
    'אחת *שתיים* שלוש *ארבע',          # odd count on the line
    'אחת ** שתיים',                     # empty
    'אחת * שתיים* שלוש',               # a space after the opening mark
    'אחת *שתיים * שלוש',               # a space before the closing mark
    'אחת ש*תיים* שלוש',                # opens inside a word
    'אחת *שתיים*ם שלוש',               # closes inside a word
    'אחת 1*שתיים* שלוש',               # a digit before it
    'אחת *כי* שלוש',                    # too few letters
    'אחת *12* שלוש',                    # no letters at all
    'שורה *ראשונה\nשנייה* כאן',         # a pair across a line break
    'עד כאן\n*\nומכאן עוד',             # the witness separator line
])
def test_ambiguous_or_empty_marks_leave_the_text_as_typed(text):
    clean, cues = parse_cues(text)
    assert cues == () and clean is text


def test_one_bad_pair_leaves_its_line_alone_and_the_next_line_still_counts():
    text = '*השעירים* ש*לו*ם\nושורה *שנייה* כאן'
    clean, cues = parse_cues(text)
    assert [c.text for c in cues] == ['שנייה']
    assert clean == '*השעירים* ש*לו*ם\nושורה שנייה כאן'


def test_punctuation_around_a_mark_is_fine():
    assert _texts('(*השעירים*), ו"*שנייה*".') == ['השעירים', 'שנייה']


def test_diacritics_final_letters_and_judeo_arabic_marks():
    clean, (a, b) = parse_cues('אמר *שָׁלוֹם* וגם *ג̇מיע* כלהם')
    assert a.text == 'שָׁלוֹם' and a.stream == 'שלומ'     # niqqud kept, final mem folded
    assert b.text == 'ג̇מיע' and b.stream == 'גמיע'       # the upper dot is not a letter
    assert 'שָׁלוֹם' in clean and 'ג̇מיע' in clean
    stream = norm_stream(clean)[0]
    assert [stream[c.q0:c.q1] for c in (a, b)] == ['שלומ', 'גמיע']


@pytest.mark.parametrize('text', [
    'ואת שני *השעירים* יקח',
    'א*ב*ג *השעירים* ד',
    '*אחת* *שתיים* *שלוש*\n*\n*ארבע*',
    'אחת *שתיים',
])
def test_the_letters_searched_never_change(text):
    """Asterisks are not letters: the clean text is the same search."""
    assert norm_stream_fast(parse_cues(text)[0]) == norm_stream_fast(text)


def test_the_minimum_is_three_letters():
    assert MIN_CUE_LETTERS == 3
    assert _texts('אחת *שלש* ארבע') == ['שלש']


def test_cue_texts_lists_each_word_once():
    assert cue_texts('*השעירים* ו *שנייה* ושוב *השעירים*') == ['השעירים', 'שנייה']
    assert cue_texts('') == [] and cue_texts('אין סימון') == []


# ---------------------------------------------------------------------------
# 2. Beside a match.
# ---------------------------------------------------------------------------

_PAGE = 'א' * 100 + 'בגדהו' + 'א' * 100


def _cue(stream):
    return Cue(text=stream, stream=stream, q0=0, q1=len(stream))


@pytest.mark.parametrize('core,found', [
    ((50, 60), False),                                     # 45 letters away
    ((50, 100 - CUE_RADIUS + 5), True),                    # the word ends at the radius
    ((50, 100 - CUE_RADIUS + 4), False),                   # one letter short of it
    ((100 + CUE_RADIUS, 150), True),                       # after it, at the radius
    ((101 + CUE_RADIUS, 150), False),
    ((102, 103), True),                                    # a core inside the word
])
def test_the_whole_word_must_lie_within_the_radius(core, found):
    hits = find_cue_hits(_PAGE, [core], [_cue('בגדהו')])
    assert bool(hits) is found
    if found:
        assert hits[0][1:] == (100, 105)


def test_the_radius_is_clipped_to_the_page():
    page = 'בגדהו' + 'א' * 50
    assert find_cue_hits(page, [(10, 30)], [_cue('בגדהו')])
    assert find_cue_hits(page[::-1], [(20, 45)], [_cue('והדגב')])


def test_two_marked_words_one_present_and_one_elsewhere_on_the_page():
    page = 'א' * 30 + 'בגד' + 'א' * 200 + 'זחט' + 'א' * 30
    hits = find_cue_hits(page, [(40, 60)], [_cue('זחט'), _cue('בגד'), _cue('כלמ')])
    assert [(c.stream, p0) for c, p0, _ in hits] == [('בגד', 30)]


def test_the_first_place_beside_any_core_and_page_order():
    page = 'בגד' + 'א' * 100 + 'בגד' + 'זחט' + 'א' * 10
    hits = find_cue_hits(page, [(90, 95), (0, 2)], [_cue('זחט'), _cue('בגד')])
    assert [(c.stream, p0) for c, p0, _ in hits] == [('בגד', 0), ('זחט', 106)]


def test_no_windows_no_hits():
    assert find_cue_hits(_PAGE, (), [_cue('בגדהו')]) == []


def test_a_row_counts_only_with_a_word_found():
    assert not has_cue_hit({}) and not has_cue_hit({'cue_hits': []})
    assert has_cue_hit({'cue_hits': [{'cue': 'x'}]})


# ---------------------------------------------------------------------------
# 3. Fusion keeps every contributor's words.
# ---------------------------------------------------------------------------

def test_fusion_lists_each_word_found_by_any_contributor_once():
    a = [{'raw_header': 'R1', 'score': 50, 'cue_hits': [{'cue': 'אחת'}], 'cue_pattern': 'אחת'}]
    b = [{'raw_header': 'R1', 'score': 40,
          'cue_hits': [{'cue': 'אחת'}, {'cue': 'שתיים'}], 'cue_pattern': 'שתיים'}]
    tag_rows(a, 'w1', '')
    tag_rows(b, 'w2', '')
    (row,) = fuse([('w1', a), ('w2', b)])
    assert [e['cue'] for e in row['cue_hits']] == ['אחת', 'שתיים']
    assert row['cue_pattern'] == 'אחת|שתיים'


def test_fusion_of_unchecked_rows_adds_no_key():
    a = [{'raw_header': 'R1', 'score': 50}]
    tag_rows(a, 'w1', '')
    (row,) = fuse([('w1', a)])
    assert 'cue_hits' not in row and 'cue_pattern' not in row
    assert merge_cue_hits([{}, {'x': 1}]) is None
    assert merge_cue_hits([{'cue_hits': []}]) == ([], '')


# ---------------------------------------------------------------------------
# 4. The searcher, on a small index.
# ---------------------------------------------------------------------------

ALEF = 0x05D0


def _aperiodic(n: int, salt: int = 0) -> str:
    out, x = [], 987_654_321 + salt
    for _ in range(n):
        x = (x * 1_103_515_245 + 12_345) & 0x7FFFFFFF
        out.append(chr(ALEF + (x >> 7) % 22))
    return ''.join(out)


class _Texts:
    def __init__(self, mapping):
        self._mapping = mapping

    def get_full_text_by_header(self, header):
        return self._mapping.get(header)


def _rid(ms: int, page: int) -> str:
    return f'99{ms:08d}_IE{ms}_P{page:07d}_FL1'


@pytest.fixture(scope='module')
def cue_corpus(tmp_path_factory):
    """Three pages carrying the same 60-letter run of the query. NEAR has the
    marked word 10 letters after the run, FAR 150 letters after it, NONE not
    at all."""
    query = _aperiodic(400, salt=1)
    word = query[300:306]
    run = query[20:80]
    near, far, none = _rid(1, 1), _rid(2, 1), _rid(3, 1)
    bodies = {rid: _aperiodic(400, salt=900 + n) for n, rid in enumerate((near, far, none))}
    texts = {
        near: bodies[near][:120] + run + bodies[near][120:130] + word + bodies[near][130:],
        far: bodies[far][:120] + run + bodies[far][120:270] + word + bodies[far][270:],
        none: bodies[none][:120] + run + bodies[none][120:],
    }
    for rid, text in texts.items():
        assert text.count(word) == (0 if rid == none else 1), rid
    records = list(texts.items()) + [(_rid(900 + k, 1), _aperiodic(300, salt=7000 + k))
                                     for k in range(20)]
    d = str(tmp_path_factory.mktemp('cues'))
    build_index(records, d, partitions=2, apply_hygiene=False)
    idx = open_index(d)
    assert idx is not None
    marked = query[:300] + ' *' + word + '* ' + query[306:]
    return idx, dict(records), query, marked, word, (near, far, none)


def _stable(result):
    """The result without the search's running time."""
    result['query_report'].pop('seconds')
    return result


def _searcher(idx, texts):
    return PassageSearcher(index=idx, text_fetcher=_Texts(texts),
                           policy=get_preset('widest-40'), render_cap=0)


def test_the_marked_word_is_found_beside_the_match_only(cue_corpus):
    idx, texts, _query, marked, word, (near, far, none) = cue_corpus
    result = _searcher(idx, texts).search_composition_logic(marked, mark_cues=True)
    rows = {r['raw_header']: r for r in result['main']}
    assert set(rows) == {near, far, none}
    assert result['cues'] == [word]
    (entry,) = rows[near]['cue_hits']
    assert entry['cue'] == word
    assert f'*{word}*' in entry['ms'] and f'*{word}*' in entry['src']
    assert rows[far]['cue_hits'] == [] and rows[none]['cue_hits'] == []
    assert re.search(rows[near]['cue_pattern'], texts[near]).group() == word
    assert rows[far]['cue_pattern'] == ''


def test_the_marks_change_nothing_else(cue_corpus):
    idx, texts, query, marked, _word, _ids = cue_corpus
    plain = _searcher(idx, texts).search_composition_logic(query)
    with_marks = _searcher(idx, texts).search_composition_logic(marked, mark_cues=True)
    for row in with_marks['main']:
        del row['cue_hits'], row['cue_pattern']
    del with_marks['cues']
    assert _stable(with_marks) == _stable(plain)


def test_without_the_flag_or_without_marks_nothing_is_added(cue_corpus):
    idx, texts, query, marked, _word, _ids = cue_corpus
    unflagged = _searcher(idx, texts).search_composition_logic(marked)
    assert 'cues' not in unflagged
    assert not any('cue_hits' in r for r in unflagged['main'])
    plain = _stable(_searcher(idx, texts).search_composition_logic(query))
    assert _stable(_searcher(idx, texts).search_composition_logic(query, mark_cues=True)) == plain


def test_each_witness_looks_for_its_own_words_and_fusion_keeps_both(cue_corpus):
    idx, texts, query, marked, word, (near, _far, _none) = cue_corpus
    witnesses = [{'id': 'w1', 'label': 'plain', 'text': query[:200]},
                 {'id': 'w2', 'label': 'marked', 'text': marked}]
    result = _searcher(idx, texts).search_composition_logic('', witnesses=witnesses, mark_cues=True)
    assert result['cues'] == [word]
    row = next(r for r in result['main'] if r['raw_header'] == near)
    assert row['witness_count'] == 2
    assert [e['cue'] for e in row['cue_hits']] == [word]


def test_a_manuscript_given_as_a_witness_is_not_parsed(cue_corpus):
    idx, texts, _query, marked, _word, (near, _far, _none) = cue_corpus
    texts = dict(texts)
    ref = _rid(77, 1)
    texts[ref] = marked                  # a page that happens to hold asterisks
    witnesses = [{'id': 'w1', 'raw_header': ref}]
    result = _searcher(idx, texts).search_composition_logic('', witnesses=witnesses, mark_cues=True)
    assert 'cues' not in result
    assert not any('cue_hits' in r for r in result['main'])


def test_rows_routed_to_filtered_by_a_filter_text_are_checked_too(cue_corpus):
    idx, texts, query, marked, word, (near, far, none) = cue_corpus
    result = _searcher(idx, texts).search_composition_logic(marked, filter_text=query, mark_cues=True)
    rows = {r['raw_header']: r for r in result['filtered']}
    assert {near, far, none} <= set(rows), 'the whole text is the filter text'
    assert [e['cue'] for e in rows[near]['cue_hits']] == [word]
    assert rows[far]['cue_hits'] == [] and rows[none]['cue_hits'] == []
