# -*- coding: utf-8 -*-
"""A search hit marked in a page's text (web/hit_marks.py), Quick View and Browse.

* a snippet shows a line break inside a hit as '‖', the page has a newline there: Quick View
  looked for the snippet's stretch literally and never marked such a hit;
* Quick View marks with the search's own pattern first, as the desktop does, so another
  version's spelling the pattern knows is marked too;
* Browse marked each word of its ?highlight= phrase apart, so a common word, or a '.', lit up
  all over the page: now the phrase where it stands whole, its words apart only where it
  does not;
* Quick View's text box is as tall as the screen allows (common.css), not NiceGUI's 16rem;
* the pattern also matches inside a longer word: Quick View finds the hit itself by its
  snippet's words (shared/snippet_hit.py), marks it -- one that runs on to the next page as far
  as this page goes -- and anchors the scroll there; Browse marks the phrase as a whole word
  where it stands so.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from shared.search_engine import SearchEngine
from web import hit_marks
from web.first_hit import HIT_ANCHOR
from web.hit_marks import (LINE_BREAK_SIGN, marked_html, merge_spans, pattern_spans, phrase_marked_html,
                           phrase_regex, phrase_spans)

ROOT = Path(__file__).resolve().parents[1]
SEARCH_RESULTS = ROOT / "web" / "pages" / "search_results.py"
BROWSE = ROOT / "web" / "pages" / "browse.py"
COMMON_CSS = ROOT / "web" / "static" / "common.css"

# T-S NS 86.13, page 2 (V0.8): the hit "הן . רבי" runs over a line break.
PAGE = "סרק שני קצב\nתלמידים היו לו לרבן יוחנן בן זכאי ואלו הן .\nרבי אליעזר בן הורקנוס : ורבי יהושע"
SNIPPET_TERM = f"הן . {LINE_BREAK_SIGN} רבי"


@pytest.fixture(autouse=True)
def _time_to_mark(monkeypatch):
    """The marks are what is tested here, not the quarter of a second they are given: on a busy machine a
    match can take longer."""
    budget = hit_marks.search_budget
    monkeypatch.setattr(hit_marks, "search_budget", lambda seconds: budget(seconds=30))


def _marks(markup, tag):
    from web.first_hit import HIT_ANCHOR   # the scroll's anchor may stand just inside a mark
    return re.findall(rf'<{tag} class="[^"]+">(.*?)</{tag}>', markup.replace(HIT_ANCHOR, ''))


# --- the pieces ---------------------------------------------------------------------------------

def test_a_snippet_stretch_is_found_over_the_line_break_it_shows_as_a_sign():
    (span,) = phrase_spans(PAGE, [SNIPPET_TERM])
    assert PAGE[span[0]:span[1]] == "הן .\nרבי"


def test_longer_phrases_win_at_the_same_place():
    assert phrase_regex(["ab", "abc"]).match("abc").group(0) == "abc"
    assert phrase_regex(["", "   ", None]) is None


def test_a_mark_over_a_line_break_is_closed_and_reopened_per_line():
    out = marked_html("x ab\ncd y", [(2, 7)], "mark", "highlight-match")
    assert out == 'x <mark class="highlight-match">ab</mark>\n<mark class="highlight-match">cd</mark> y'
    for line in out.split("\n"):
        assert line.count("<mark") == line.count("</mark>")


def test_marked_text_is_escaped_inside_and_out():
    out = marked_html('<a> & "b"', [(0, 3)], "span", "highlight-term")
    assert out == '<span class="highlight-term">&lt;a&gt;</span> &amp; &quot;b&quot;'


def test_the_lines_with_a_mark_and_their_numbers():
    from web.hit_marks import marked_lines
    text = 'aa\n\nbb <cc> dd\nee ff'
    spans = [(text.index('cc'), text.index('cc') + 2), (text.index('dd'), text.index('ee') + 2)]
    mark = '<mark class="highlight-match">'
    assert marked_lines(text, spans) == [
        (3, f'bb &lt;{mark}cc</mark>&gt; {mark}dd</mark>'), (4, f'{mark}ee</mark> ff')]
    assert marked_lines(text, spans, most=1)[-1][0] == 3 and marked_lines(text, []) == []


def test_the_search_pattern_spans_a_line_break_through_its_word_separator():
    pattern = "(הן)[^\\w֐-׿']+(רבי)"
    (span,) = pattern_spans(PAGE, pattern)
    assert PAGE[span[0]:span[1]] == "הן .\nרבי"


def test_no_pattern_or_a_broken_one_marks_nothing():
    assert pattern_spans(PAGE, None) == [] and pattern_spans(PAGE, "") == []
    assert pattern_spans(PAGE, "(unclosed") == []


# --- Quick View ---------------------------------------------------------------------------------

def _quick_view(text, terms, pattern=None, snippet=None, crossing=False):
    from web.pages.search_results import _apply_highlight_marks
    return _apply_highlight_marks(text, terms, pattern, snippet, crossing)


def _text_before_anchor(markup):
    import html
    before = markup[:markup.index(HIT_ANCHOR)].replace('<br>', '\n')
    return html.unescape(re.sub(r'<[^>]+>', '', before))


WORD_PAGE = "ויאמר משה אל העם\nשורה ראשונה\nוענו כולם ואמרו לו אמר רבי יהודה בן בתירא\nסוף הדף"
# The result's snippet as the engine makes it for the hit, the אמר before רבי.
WORD_SNIPPET = SearchEngine._highlight_by_span(None, WORD_PAGE, (WORD_PAGE.index("אמר רבי"),
                                                                WORD_PAGE.index("אמר רבי") + 3))


def test_quick_view_anchors_the_hit_its_snippet_places_not_the_first_match():
    out = _quick_view(WORD_PAGE, ["אמר"], "(אמר)", WORD_SNIPPET)
    assert _text_before_anchor(out) == WORD_PAGE[:WORD_PAGE.index("אמר רבי")]
    assert _marks(out, "mark") == ["אמר"] * 3             # the pattern's marks are kept (ויאמר, ואמרו)


def test_quick_view_marks_a_hit_that_runs_on_to_the_next_page():
    page = "שורה ראשונה כאן\nותני עלה אמר"
    snippet = "ראשונה כאן ‖ ותני עלה *אמר ‖ רבי* יוחנן"
    pattern = "(אמר)[^\\w\u0590-\u05FF']+(רבי)"
    out = _quick_view(page, [f"אמר {LINE_BREAK_SIGN} רבי"], pattern, snippet, crossing=True)
    assert _marks(out, "mark") == ["אמר"]
    assert _text_before_anchor(out) == page[:page.rindex("אמר")]
    # a row that does not cross: a page ending with the hit's first word is not its hit
    assert _marks(_quick_view(page, [f"אמר {LINE_BREAK_SIGN} רבי"], pattern, snippet), "mark") == []


def test_quick_view_without_the_snippets_words_has_no_anchor():
    out = _quick_view("טקסט אחר לגמרי אמר רבי", ["אמר"], "(אמר)", WORD_SNIPPET)
    assert HIT_ANCHOR not in out and _marks(out, "mark") == ["אמר"]


def test_a_title_or_shelfmark_row_links_browse_with_no_phrase():
    # its snippet is the page's opening: an edition's *note* in it is no hit to scroll to
    from web.pages.search_results import _browse_match_params
    assert _browse_match_params({"metadata_only": False, "snippet": "א *הערה* ב"}, "א *הערה* ב") == ""
    assert _browse_match_params({"snippet": "א *אמר* ב"}, "א *אמר* ב") == "&highlight=%D7%90%D7%9E%D7%A8"


def test_a_phrase_is_found_where_it_overlaps_an_earlier_match():
    text = "ויאמר אמר אמר"
    assert (text.index(" אמר") + 1, len(text)) in phrase_spans(text, ["אמר אמר"])
    assert _marks(phrase_marked_html(text, "אמר אמר"), "span") == ["אמר אמר"]


def test_overlapping_and_touching_spans_are_merged():
    assert merge_spans([(5, 8), (0, 2), (1, 3), (3, 4), (9, 9), None]) == [(0, 4), (5, 8)]


def test_quick_view_marks_a_hit_that_runs_over_a_line_break():
    out = _quick_view(PAGE, [SNIPPET_TERM])
    assert _marks(out, "mark") == ["הן .", "רבי"]          # one mark per line
    assert out.count("<br>") == PAGE.count("\n")


def test_quick_view_marks_with_the_search_pattern_first():
    # the pattern knows a spelling the snippet's stretch does not: another version's text
    text = "ואלו הן\nדבי אליעזר"
    pattern = "(הן)[^\\w֐-׿']+(רבי|דבי)"
    assert _marks(_quick_view(text, [SNIPPET_TERM]), "mark") == []
    assert _marks(_quick_view(text, [SNIPPET_TERM], pattern), "mark") == ["הן", "דבי"]


def test_quick_view_falls_back_to_the_snippet_where_the_pattern_finds_nothing():
    assert _marks(_quick_view(PAGE, [SNIPPET_TERM], "(זזזז)"), "mark") == ["הן .", "רבי"]


def test_quick_view_passes_the_results_pattern_at_both_call_sites():
    src = SEARCH_RESULTS.read_text(encoding="utf-8")
    calls = [n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == "_apply_highlight_marks"]
    assert len(calls) == 2
    for call in calls:
        assert ast.unparse(call.args[2]) == "adv_state.highlight_pattern", ast.unparse(call)
        assert ast.unparse(call.args[3]) == "adv_state.highlight_snippet", ast.unparse(call)
        assert ast.unparse(call.args[4]) == "adv_state.highlight_crossing", ast.unparse(call)
    assert "adv_state.highlight_pattern = result.get('highlight_pattern') or None" in src
    assert "adv_state.highlight_crossing = bool(result.get('cross_page'))" in src
    # the snippet places the hit on the result's own page, or the page an unidentified
    # scholarly-transcription hit opens on
    assert ("if _on_result_page or _hit_scope_version(result, adv_state, page)" in src
            and "adv_state.highlight_snippet = (hit_snippet" in src)
    # a title, shelfmark or catalogue row's snippet is the page's opening: no hit, no terms
    assert ("hit_snippet = snippet if 'metadata_only' not in result and snippet_marks_hit(snippet) else None"
            in src)
    assert "adv_state.highlight_terms = _SNIPPET_MATCH_RE.findall(hit_snippet)" in src


# --- Browse -------------------------------------------------------------------------------------

def test_browse_marks_the_phrase_where_it_stands_whole_and_nothing_else():
    text = "ורבי יוסי הכהן\nואלו הן .\nרבי אליעזר. רבי שמעון"
    out = phrase_marked_html(text, "הן . רבי")
    assert _marks(out, "span") == ["הן .", "רבי"]          # the hit, not every רבי or '.'


def test_browse_marks_the_words_apart_where_the_phrase_is_not_whole():
    out = phrase_marked_html("רבי אליעזר. ואלו הן", "הן . רבי")
    assert sorted(_marks(out, "span")) == ["הן", "רבי"]    # the '.' alone is not a word to mark


def test_browse_marks_the_phrase_as_a_whole_word_where_it_stands_so():
    assert _marks(phrase_marked_html("ויאמר משה\nאמר רבי", "אמר"), "span") == ["אמר"]
    assert phrase_marked_html("ויאמר משה\nאמר רבי", "אמר").index('class=') > "ויאמר משה".__len__()
    # inside a word only: marked there, better than nothing (a Regex search's hit)
    assert _marks(phrase_marked_html("ויאמר משה", "אמר"), "span") == ["אמר"]


def test_browse_marks_each_word_apart_as_a_whole_word_where_it_stands_so():
    out = phrase_marked_html("כהן אחד\nרבי יוסי ואלו הן", "הן . רבי")
    assert _marks(out, "span") == ["רבי", "הן"]           # not the הן inside כהן


def test_browse_without_a_phrase_only_escapes():
    assert phrase_marked_html("a <b>", None) == "a &lt;b&gt;"
    assert phrase_marked_html("", "x") == ""


def test_browse_highlight_text_is_the_shared_rule():
    tree = ast.parse(BROWSE.read_text(encoding="utf-8"))
    fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "highlight_text")
    assert "phrase_marked_html(text, state.highlight_terms)" in ast.unparse(fn)


# --- Quick View's text box ----------------------------------------------------------------------

def test_quick_view_text_box_fills_the_screen_beside_the_image():
    src = SEARCH_RESULTS.read_text(encoding="utf-8")
    assert "ui.scroll_area().classes('w-full adv-text-scroll')" in src
    assert "max-height: 70vh;" not in src                   # never reached: 16rem held it
    css = COMMON_CSS.read_text(encoding="utf-8")
    # Since the design review of 2026-12 the text's card fills what Quick View's bars leave, however
    # many lines they wrap to (a fixed calc(100vh - 380px) left the image's foot under the fold): the
    # scroll area is a size container, the card 100cqh tall with a floor, its text filling the card.
    assert not re.search(r"\.adv-text-col \.adv-text-scroll \{", css), "a fixed height fights the card's"
    wide = css[css.index(".adv-scroll > .q-scrollarea__container { container-type: size; }"):]
    card = re.search(r"\.adv-text-col \.qv-text-card:has\(\.adv-text-scroll\),[^{]*\{([^}]*)\}", wide)
    assert card and "100cqh" in card.group(1) and "20rem" in card.group(1)
    assert ".adv-text-col .qv-text-body > .adv-text-scroll { height: 100%; }" in wide
    # a phone's text scrolls with the dialog: its rule still overrides every height
    phone = css[css.index("@media (max-width: 640px) {", css.index(".adv-tabs { display: none; }")):]
    assert ".adv-text-col .q-scrollarea," in phone[:1200] and "height: auto !important" in phone[:1200]
