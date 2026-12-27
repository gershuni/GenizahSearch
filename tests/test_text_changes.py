# -*- coding: utf-8 -*-
"""What a correction changed (shared/text_changes.py)."""
from __future__ import annotations

import random

import pytest

from shared.text_changes import IN, OUT, SAME, Change, Fold, compare, folded, sides


def _after(comparison):
    """The corrected page as the pieces give it back: what stayed and what was put in."""
    return [' '.join(p.text for p in line if p.kind != OUT) for line in comparison.lines]


def _before(comparison):
    return ' '.join(p.text for line in comparison.lines for p in line if p.kind != IN)


def test_one_word_is_marked_where_it_stands():
    got = compare('קנה וקגמון עם כל\nעצי לבונה', 'קנה וקנמון עם כל\nעצי לבונה')
    assert got.lines == (((SAME, 'קנה'), (OUT, 'וקגמון'), (IN, 'וקנמון'), (SAME, 'עם כל')), ((SAME, 'עצי לבונה'),))
    assert got.changes == (Change('וקגמון', 'וקנמון', 'קנה', 'עם'),)
    assert not got.rewritten and not got.same_words


def test_a_word_taken_out_stays_on_the_line_it_was_on():
    got = compare('א ב ג\nד ה', 'א ב\nד ה')
    assert got.lines == (((SAME, 'א ב'), (OUT, 'ג')), ((SAME, 'ד ה'),))
    assert compare('ג א ב', 'א ב').lines == (((OUT, 'ג'), (SAME, 'א ב')),)


@pytest.mark.parametrize('before,after', [
    ('שלום', 'שָׁלוֹם'),              # vowels added
    ('בג', 'בגׄ'),                    # a dot above
    ('לתל[', 'לת[לתא'),               # a bracket moved
    ('\u05e9\u05c1\u05b8', '\u05e9\u05b8\u05c1'),   # the same marks in another order: nothing is normalized
])
def test_words_are_compared_as_written(before, after):
    assert compare(f'א {before} ב', f'א {after} ב').changes == (Change(before, after, 'א', 'ב'),)


def test_lines_broken_elsewhere_are_no_change_of_words():
    got = compare('א ב\nג ד', 'א\nב ג\r\nד')
    assert got.same_words and got.share == 0
    assert _after(got) == ['א', 'ב ג', 'ד']


@pytest.mark.parametrize('before,after,share', [('', 'א ב', 1.0), ('א ב', '', 1.0), (None, None, 0.0), ('', '', 0.0)])
def test_an_empty_side(before, after, share):
    got = compare(before, after)
    assert got.share == share
    assert _before(got) == (before or '') and ' '.join(_after(got)) == (after or '')


def test_a_page_read_anew_says_so():
    assert compare('א ב ג ד', 'ה ו ז ד').rewritten
    assert not compare('א ב ג ד', 'א ב ג ה').rewritten


def test_both_texts_can_be_read_back_from_the_pieces():
    rng = random.Random(7)
    words = ['אמר', 'רב', 'הונא', 'את', 'של', 'כל', 'ולא', '[', ']תא']
    for _ in range(300):
        a = [rng.choice(words) for _ in range(rng.randrange(40))]
        b = [w for w in a if rng.random() > .2]
        for _ in range(rng.randrange(5)):
            b.insert(rng.randrange(len(b) + 1), rng.choice(words))
        lines = [' '.join(b[i:i + 6]) for i in range(0, len(b), 6)]
        got = compare(' '.join(a), '\n'.join(lines))
        assert _before(got) == ' '.join(a)
        assert [line for line in _after(got) if line] == lines
        assert 0 <= got.share <= 1


def test_long_runs_of_unchanged_lines_are_folded():
    page = [f'שורה {n}' for n in range(12)]
    changed = list(page)
    changed[6] = 'שורה אחרת'
    lines = compare('\n'.join(page), '\n'.join(changed)).lines
    got = folded(lines)
    assert [type(x) is Fold for x in got] == [True, False, False, False, True]
    assert (len(got[0].lines), len(got[-1].lines)) == (5, 4)
    assert [line for x in got for line in (x.lines if type(x) is Fold else [x])] == list(lines)


def test_a_short_run_and_an_unchanged_page_are_left_whole():
    page = '\n'.join(f'שורה {n}' for n in range(5))
    assert not any(type(x) is Fold for x in folded(compare(page, page).lines))
    assert not any(type(x) is Fold for x in folded(compare(page, page.replace('0', 'x')).lines, shortest=4))


# --- the two texts side by side ---------------------------------------------------------------------

def test_each_side_marks_the_words_only_it_has():
    before, after = sides('קנה וקגמון עם כל\nעצי לבונה', 'קנה וקנמון עם\nעצי הלבונה מר')
    assert before == ((SAME, 'קנה '), (OUT, 'וקגמון'), (SAME, ' עם '), (OUT, 'כל'), (SAME, '\nעצי '), (OUT, 'לבונה'))
    assert after == ((SAME, 'קנה '), (IN, 'וקנמון'), (SAME, ' עם\nעצי '), (IN, 'הלבונה מר'))


@pytest.mark.parametrize('end', ['\n', '\r\n', '\n\n  '])
def test_a_mark_ends_with_its_line(end):
    before, _after_side = sides(f'א ב ג{end}ד  ה ו', 'א ו')
    assert before == ((SAME, 'א '), (OUT, 'ב ג'), (SAME, end), (OUT, 'ד  ה'), (SAME, ' ו'))


@pytest.mark.parametrize('before,after', [('', ''), (None, None), ('', 'א ב'), ('א ב', None), ('  א\n', 'א')])
def test_sides_of_an_empty_text(before, after):
    assert [''.join(p.text for p in side) for side in sides(before, after)] == [before or '', after or '']


def test_the_sides_are_the_texts_unchanged_and_agree_with_the_comparison():
    rng = random.Random(7)
    words, gaps = ['א', 'בּ', 'ג[', 'ד', 'ה'], [' ', '  ', '\n', '\r\n', ' \n ', '\t']
    for _ in range(300):
        a, b = (''.join(rng.choice(words) + rng.choice(gaps) for _ in range(rng.randrange(12))) for _ in range(2))
        before, after = sides(a, b)
        assert (''.join(p.text for p in before), ''.join(p.text for p in after)) == (a, b)
        changes = compare(a, b).changes
        assert [w for p in before if p.kind == OUT for w in p.text.split()] == [w for c in changes for w in c.before.split()]
        assert [w for p in after if p.kind == IN for w in p.text.split()] == [w for c in changes for w in c.after.split()]
        assert not any('\n' in p.text for p in (*before, *after) if p.kind != SAME)
