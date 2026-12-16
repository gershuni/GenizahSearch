# -*- coding: utf-8 -*-
"""Where a result's hit stands in a page's text, by its snippet's words (shared/snippet_hit.py).

The search's pattern also matches inside a longer word (Exact, Variants and Fuzzy accept only a
whole word), so its first match on the page is not always the hit; the snippet's words around
the hit pin it down. Used by Quick View (web) and the desktop's text views.

The snippets here are made by the engine's own snippet builder (SearchEngine._highlight_by_span)
from the span the search accepted.
"""
from __future__ import annotations

import time

import pytest

from shared.search_engine import SearchEngine
from shared.snippet_hit import snippet_hit_span


def _snippet(text, start, end, for_file=False):
    """The result's snippet for a hit at text[start:end] (the table's, or the file's)."""
    return SearchEngine._highlight_by_span(None, text, (start, end), for_file)


def _at(text, needle, nth=0):
    i = -1
    for _ in range(nth + 1):
        i = text.index(needle, i + 1)
    return i, i + len(needle)


FILLER = "\n".join(f"שורה מספר {i} בדף" for i in range(12))
PAGE = f"ויאמר משה אל העם\n{FILLER}\nוענו כולם ואמרו לו אמר רבי יהודה בן בתירא\n{FILLER}"


@pytest.mark.parametrize("for_file", [False, True], ids=["table", "file"])
def test_the_hit_is_the_one_its_words_surround_not_the_first_match(for_file):
    hit = _at(PAGE, "אמר רבי")
    hit = (hit[0], hit[0] + 3)
    assert snippet_hit_span(PAGE, _snippet(PAGE, *hit, for_file)) == hit
    assert PAGE.index("אמר") < hit[0]                       # inside ויאמר, first


def test_a_hit_over_a_line_break():
    page = f"{FILLER}\nתלמידים היו לו לרבן יוחנן בן זכאי ואלו הן .\nרבי אליעזר בן הורקנוס\n{FILLER}"
    start = page.index("הן .")
    hit = (start, page.index("רבי אליעזר") + 3)
    assert snippet_hit_span(page, _snippet(page, *hit)) == hit


@pytest.mark.parametrize("after", ["", " לו שם"], ids=["page-end", "mid-page"])
def test_the_same_words_before_and_a_longer_word_earlier_do_not_mislead_it(after):
    # ten identical words before both; the earlier one is אמרו, the search accepted אמר
    words = " ".join(["דבר"] * 10)
    page = f"{words} אמרו לו שם\n{FILLER}\n{words} אמר{after}"
    start = page.rindex("אמר")
    assert snippet_hit_span(page, _snippet(page, start, start + 3)) == (start, start + 3)


def test_a_line_break_where_the_snippet_shows_one_and_none_where_it_does_not():
    # a search at the start of a line: the same words run on mid-line earlier
    page = f"{FILLER}\nכך היה אמר רבי יהודה\n{FILLER}\nכך היה\nאמר רבי יהודה\n{FILLER}"
    hit = _at(page, "אמר רבי", nth=1)
    assert snippet_hit_span(page, _snippet(page, *hit)) == hit


@pytest.mark.parametrize("line", ["אמר.", "[אמר]", "(אמר) ."], ids=["full-stop", "brackets", "parentheses"])
def test_a_hit_beside_a_mark_on_a_line_of_its_own(line):
    # the pattern matches inside ויאמר first; the search accepted the whole word
    page = f"ויאמר משה\n{FILLER}\n{line}\n{FILLER}"
    start = page.index(line) + line.index("אמר")
    assert snippet_hit_span(page, _snippet(page, start, start + 3)) == (start, start + 3)


@pytest.mark.parametrize("words_after", [True, False], ids=["page-of-a-document", "last-page"])
def test_a_hit_at_the_end_of_a_line_or_the_text_is_the_last_of_like_ones(words_after):
    # a position search: the same eight words before an earlier, mid-line אמר it rejected
    words = " ".join(["דבר"] * 10)
    page = f"{words} אמר לו שם\n{FILLER}\n{words} אמר"
    # the snippet of a whole-document match: the next page's words after the hit, not here
    content = page + ("\nעמוד הבא מתחיל כאן ועוד מילים רבות מאוד בשורה הזאת" if words_after else "")
    start = page.rindex("אמר")
    assert snippet_hit_span(page, _snippet(content, start, start + 3)) == (start, start + 3)


def test_a_hit_at_a_line_start_stays_at_one_in_another_version_of_the_page():
    # a correction changed the line before the hit: its words are not looked for, and the
    # words after it also follow an earlier, mid-line occurrence
    tail = "רבי יהודה בן בתירא אומר דבר זה ועוד כך"
    page = f"{FILLER}\nדבר אחר\nאמר {tail}\n{FILLER}"
    start = page.index(f"\nאמר {tail}") + 1
    corrected = f"דבר שונה אמר {tail}\nמילה אחרת\nאמר {tail}\n{FILLER}"
    at = corrected.rindex(f"אמר {tail}")
    assert snippet_hit_span(corrected, _snippet(page, start, start + 3)) == (at, at + 3)


def test_the_mark_a_hit_touches_holds_where_the_words_after_it_differ():
    # a correction changed the line after the hit; the same words also stand before אמרו
    words = " ".join(["דבר"] * 10)
    page = f"{words} אמרו\n{FILLER}\n{words} אמר.\nשורה הבאה כאן\n{FILLER}"
    start = page.index("אמר.")
    corrected = page.replace("שורה הבאה כאן", "שורה אחרת לגמרי")
    at = corrected.index("אמר.")
    assert snippet_hit_span(corrected, _snippet(page, start, start + 3)) == (at, at + 3)


@pytest.mark.parametrize("for_file", [False, True], ids=["table", "file"])
def test_a_regex_hit_that_starts_with_a_line_break(for_file):
    # the search matched '\nאמר': the same words before it stand mid-line earlier
    page = f"{FILLER}\nדבר אחד אמר שם\n{FILLER}\nדבר אחד\nאמר שם\n{FILLER}"
    at = page.index("דבר אחד\nאמר") + len("דבר אחד\n")
    assert snippet_hit_span(page, _snippet(page, at - 1, at + 3, for_file)) == (at, at + 3)


def test_a_hit_inside_a_word_touches_its_neighbours():
    page = f"{FILLER}\nותאמר האשה ויאמר האיש\n{FILLER}"
    start = page.index("ויאמר") + 2
    assert snippet_hit_span(page, _snippet(page, start, start + 3)) == (start, start + 3)


def test_a_hit_near_the_edge_of_the_page_keeps_its_whole_edge_words():
    page = "וכן אמר"                                   # the only word beside it is the page's first
    assert snippet_hit_span(page, _snippet(page, 4, 7)) == (4, 7)
    assert snippet_hit_span(page, _crossing(page, "רבי יוחנן", ["אמר", "רבי"]), crossing=True) == (4, 7)


def _crossing(page, nxt, hit_words):
    """A crossing row: the seam's text, its snippet, as the engine builds them."""
    seam = page + "\n" + nxt
    start = len(page) - len(hit_words[0])
    end = len(page) + 1 + len(" ".join(hit_words[1:]))
    return _snippet(seam, start, end)


def test_a_hit_that_runs_on_to_the_next_page_stands_as_far_as_this_page_goes():
    page = f"{FILLER}\nותני עלה אמר"
    snippet = _crossing(page, "רבי יוחנן וכו", ["אמר", "רבי"])
    end = len(page)
    assert snippet_hit_span(page, snippet, crossing=True) == (end - 3, end)
    assert snippet_hit_span(page, snippet) is None                      # not a crossing row
    assert snippet_hit_span(page + " עוד", snippet, crossing=True) is None


@pytest.mark.parametrize("page, first", [
    ("אמר", "אמר"),                                          # a page of one word
    (f"{FILLER}\nויאמר רבי שמעון\nותני עלה [אמר]", "אמר"),   # a mark at the page's end
    (f"{FILLER}\nותני עלה אמר", "אמר"),
], ids=["one-word-page", "bracketed", "plain"])
def test_a_crossing_found_from_the_document_the_engine_searched(page, first):
    # the snippet of a match in a whole-manuscript document: the page before, this page and
    # the next joined by newlines (shared/index_seams.py)
    before, nxt = "עמוד קודם ובו מילים\nושורה אחרונה", "רבי יוחנן וכו"
    content = f"{before}\n{page}\n{nxt}"
    start = len(before) + 1 + page.rindex(first)
    end = len(before) + 1 + len(page) + 1 + len("רבי")
    expected = (page.rindex(first), len(page))
    assert snippet_hit_span(page, _snippet(content, start, end), crossing=True) == expected
    assert snippet_hit_span(page, _snippet(content, start, end, for_file=True), crossing=True) == expected


def test_a_crossing_hit_crosses_where_the_snippet_shows_the_pages_join():
    # 'אמר אמר רבי' starts at the page's last אמר: the one before it is not the hit
    page, nxt = f"{FILLER}\nאמר\nאמר", "אמר רבי"
    content = f"{page}\n{nxt}"
    start = page.rindex("אמר")
    snippet = _snippet(content, start, len(content) - len(""))
    assert snippet_hit_span(page, snippet, crossing=True) == (start, len(page))


@pytest.mark.parametrize("for_file", [False, True], ids=["table", "file"])
def test_a_crossing_regex_hit_that_starts_with_a_line_break(for_file):
    # Regex '\nאמר\s+רבי': the hit opens with the newline before אמר
    page, nxt = f"{FILLER}\nותני עלה\nאמר", "רבי יוחנן"
    content = f"{page}\n{nxt}"
    at = page.rindex("אמר")
    snippet = _snippet(content, at - 1, len(page) + 1 + len("רבי"), for_file)
    assert snippet_hit_span(page, snippet, crossing=True) == (at, len(page))


def test_a_crossing_hit_is_placed_by_the_words_before_it_first():
    # 'אמן אמן ואמן' starts at the page's last אמן; the page also ends 'אמן\nאמן' a line earlier
    page, nxt = f"{FILLER}\nאמן\nאמן", "אמן\nואמן"
    content = f"{page}\n{nxt}"
    at = page.rindex("אמן")
    snippet = _snippet(content, at, len(content))
    assert snippet_hit_span(page, snippet, crossing=True) == (at, len(page))
    # a version whose earlier lines differ: its line alone places it
    page2 = f"{FILLER}\nשורה שתוקנה כאן\nותני עלה אמר"
    content2 = f"{FILLER}\nשורה קודמת\nותני עלה אמר\nרבי יוחנן"
    at2 = content2.rindex("אמר")
    snippet2 = _snippet(content2, at2, content2.rindex("רבי") + 3)
    assert snippet_hit_span(page2, snippet2, crossing=True) == (page2.rindex("אמר"), len(page2))


def test_a_crossing_hit_is_placed_by_the_words_this_page_holds_of_those_before_it():
    # the snippet reaches back into the page before ('דף קודם'), which this page does not hold
    prev, page, nxt = "דף קודם", "הקדמה\nאמן\nאמן", "אמן\nואמן"
    content = f"{prev}\n{page}\n{nxt}"
    start = len(prev) + 1 + page.rindex("אמן")
    snippet = _snippet(content, start, len(content))
    assert snippet_hit_span(page, snippet, crossing=True) == (page.rindex("אמן"), len(page))


@pytest.mark.parametrize("prev", ["שרו לך", "לך"], ids=["shortened", "whole-first-word"])
def test_the_context_starts_a_word_on_the_page(prev):
    # 'מלך מלך ימלוך' from the page's first מלך: 'לך' of the page before is not the end of מלך
    page, nxt = "מלך\nמלך", "ימלוך לעולם"
    content = f"{prev}\n{page}\n{nxt}"
    start = len(prev) + 1
    snippet = _snippet(content, start, content.index("ימלוך") + len("ימלוך"))
    assert snippet_hit_span(page, snippet, crossing=True) == (0, len(page))


def test_a_first_word_the_window_cut_may_end_a_longer_word_on_the_page():
    # the line's one word before the hit is longer than the window: the snippet holds its end
    word = "ובכל" * 20
    page = f"{FILLER}\n{word} אמר"
    content = f"{page}\nרבי יוחנן"
    at = page.rindex("אמר")
    snippet = _snippet(content, at, len(page) + 1 + len("רבי"))
    assert snippet.startswith(word[-59:])
    assert snippet_hit_span(page, snippet, crossing=True) == (at, len(page))


def test_a_crossing_hit_after_a_line_break_must_start_a_line_on_the_page():
    # Regex '\nאמר\s+רבי': a version whose אמר does not start its line holds no such hit
    page = f"{FILLER}\nשורה קודמת\nאמר"
    content = f"{page}\nרבי יוחנן"
    at = page.rindex("אמר")
    snippet = _snippet(content, at - 1, len(page) + 1 + len("רבי"))
    assert snippet_hit_span(page, snippet, crossing=True) == (at, len(page))
    assert snippet_hit_span(f"{FILLER}\nשורה קודמת אמר", snippet, crossing=True) is None


def test_a_crossing_hit_opening_with_a_long_run_of_spaces_is_read_once():
    gap = " " * 40_000
    page = f"{FILLER}\nותני עלה{gap}אמר"
    content = f"{page}\nרבי יוחנן"
    at = page.rindex("אמר")
    snippet = _snippet(content, len(page) - 3 - len(gap), len(page) + 1 + len("רבי"))
    started = time.perf_counter()
    assert snippet_hit_span(page, snippet, crossing=True) == (at, len(page))
    assert time.perf_counter() - started < 0.5          # a split of the run: seconds


@pytest.mark.parametrize("for_file", [False, True], ids=["table", "file"])
def test_the_pages_own_asterisks_around_the_hit_read_as_the_snippets_spaces(for_file):
    # Variants (אמר|אמד): ויאמר first; the hit אמד between words the page joins with `*`
    page = f"ויאמר משה אל העם\n{FILLER}\nותני*עלה אמד רבי*יהודה\n{FILLER}"
    hit = _at(page, "אמד")
    assert snippet_hit_span(page, _snippet(page, *hit, for_file)) == hit
    # ... and a hit the page's `*` touches on both sides
    page = f"ויאמר משה\n{FILLER}\nותני עלה*אמד*רבי יהודה\n{FILLER}"
    hit = _at(page, "אמד")
    assert snippet_hit_span(page, _snippet(page, *hit, for_file)) == hit


def test_a_crossing_hit_on_a_page_ending_with_an_asterisk():
    # the snippet shows the page's own '*' as a space
    page, nxt = f"{FILLER}\nותני עלה אמר*", "רבי יוחנן"
    content = f"{page}\n{nxt}"
    start = page.rindex("אמר")
    snippet = _snippet(content, start, len(page) + 1 + len("רבי"))
    assert snippet_hit_span(page, snippet, crossing=True) == (start, start + 3)


def test_a_crossing_hit_must_start_its_line_where_the_snippet_shows_it_does():
    content = "שורה קודמת\nאמר\nרבי יוחנן"
    snippet = _snippet(content, content.index("אמר"), len(content) - len(" יוחנן"))
    assert snippet_hit_span("שורה קודמת\nאמר", snippet, crossing=True) == (11, 14)
    assert snippet_hit_span("שורה קודמת ויאמר", snippet, crossing=True) is None


def test_a_page_ending_inside_the_hits_first_word_is_not_its_start():
    snippet = _crossing(f"{FILLER}\nותני עלה אמר", "רבי יוחנן וכו", ["אמר", "רבי"])
    assert snippet_hit_span(f"{FILLER}\nותני עלה אמ", snippet, crossing=True) is None


def test_a_row_that_does_not_cross_is_never_given_a_page_end():
    # another version ending with the hit's first word
    page = f"{FILLER}\nוענו כולם ואמרו לו אמר רבי יהודה"
    hit = _at(page, "אמר רבי")
    other = f"{FILLER}\nוענו כולם ואמרו לו אמר"
    assert snippet_hit_span(other, _snippet(page, *hit)) is None


def test_a_long_repetitive_crossing_at_a_line_start_is_linear():
    # every border of the repeated words a candidate: each is checked in constant time (a page
    # prefix copied for each took seconds)
    words = " ".join(["אמר"] * 8192)
    page = f"{FILLER}\n{words}"
    content = f"{page}\n{words} רבי"
    start = len(FILLER) + 1
    snippet = _snippet(content, start, len(content))
    started = time.perf_counter()
    assert snippet_hit_span(page, snippet, crossing=True) == (start, len(page))
    assert snippet_hit_span(page + " x", snippet, crossing=True) is None
    assert time.perf_counter() - started < 1.5


def test_a_long_run_of_spaces_inside_a_hit_is_read_once():
    gap = " " * 40_000
    page = f"{FILLER}\nותני עלה אמר{gap}רבי יוחנן\n{FILLER}"
    at = page.index("אמר")
    snippet = f"ותני עלה *אמר{gap}רבי* יוחנן"
    started = time.perf_counter()
    assert snippet_hit_span(page, snippet) == (at, at + 3 + len(gap) + 3)
    assert time.perf_counter() - started < 0.5          # read from every position: seconds


def test_a_line_start_is_read_from_the_spaces_before_it_only():
    from shared.snippet_hit import _line_starts
    page = ("מלה " * 250_000) + "\n  אמר"
    at = page.rindex("אמר")
    started = time.perf_counter()
    assert all(_line_starts(page, at) for _ in range(5_000))
    assert time.perf_counter() - started < 0.5          # a copy of the page before it: minutes
    assert not _line_starts(page, page.rindex("מלה")) and _line_starts("אמר", 0)
    assert _line_starts("x\n * אמר", 5) and not _line_starts("x * אמר", 4)


@pytest.mark.parametrize("size, seconds", [(512, 0.2), (8192, 1.0)])
def test_a_long_hit_is_placed_or_given_up_in_linear_time(size, seconds):
    # compared once from the page's end: 8,192 words cost what a few compiled patterns do
    # (a prefix-by-prefix comparison took seconds)
    hit_words = [f"מלה{i % 7}" for i in range(size)]
    hit = " ".join(hit_words)
    page = FILLER + "\n" + hit
    seam = page + "\nהמשך בעמוד הבא"
    snippet = _snippet(seam, len(FILLER) + 1, len(seam))
    started = time.perf_counter()
    assert snippet_hit_span(FILLER * 40, snippet, crossing=True) is None
    assert snippet_hit_span(page, snippet, crossing=True) == (len(FILLER) + 1, len(page))
    assert time.perf_counter() - started < seconds


@pytest.mark.parametrize("text, snippet", [
    ("טקסט אחר לגמרי אמר רבי", _snippet(PAGE, PAGE.index("אמר רבי"), PAGE.index("אמר רבי") + 3)),
    (PAGE, "no mark here"),
    (PAGE, "**"),
    ("", "a *b* c"), (PAGE, None), (PAGE, ""),
])
def test_nothing_is_placed_without_the_words(text, snippet):
    assert snippet_hit_span(text, snippet) is None


def test_regex_characters_are_literal():
    page = f"{FILLER}\nx (a+b) [c] y אמר z w\n{FILLER}"
    hit = _at(page, "אמר")
    assert snippet_hit_span(page, _snippet(page, *hit)) == hit
