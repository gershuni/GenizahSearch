# -*- coding: utf-8 -*-
"""Desktop: a result's text opens scrolled to its first search hit (desktop/widgets::scroll_to_first_match).

* the helper puts the hit a third of the way down the view, and the text cursor on it: where the
  result's snippet places it by the words around it (the pattern also matches inside a longer
  word, lines before the hit), else the first hit the view draws (an edition's exact mark, a hit
  marked from its page spans), else the pattern's first match;
* the Manuscript Viewer scrolls there again when the edition the source policy chose (or the reader)
  replaces the page's text -- that render used to leave the pane at its top;
* Browse, opened from a search or parallels result (open_result_in_browse), keeps the search:
  ``browse_load()`` used to drop it at once, so the page showed no hit at all. The folio it opens
  on scrolls to the hit; another folio of the manuscript keeps the marks but starts at its top;
  another manuscript drops the search;
* the website's twin: tests/test_first_hit.py.

Marked `gui`: real (offscreen) Qt widgets.
"""
from __future__ import annotations

import inspect
import os
from types import MethodType, SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QCoreApplication  # noqa: E402
from PyQt6.QtWidgets import QApplication, QTextBrowser  # noqa: E402

from desktop.result_dialog import ResultDialog  # noqa: E402
from desktop.widgets import (  # noqa: E402
    exact_hit_at, first_drawn_hit, mark_hits, page_text_shown, result_hit, result_hit_snippet,
    result_page_hit, scroll_to_first_match,
)
from desktop import browse_hit  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from shared.search_engine import SearchEngine  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication(["pytest"])

PAGE = "\n".join(f"שורה {i}" for i in range(120)) + "\nוכן אמר רבי יהודה\n" + "\n".join(
    f"סוף {i}" for i in range(60))
PATTERN = "(אמר)[^\\w֐-׿']+(רבי)"


def _settle():
    for _ in range(5):
        QCoreApplication.processEvents()


def _view():
    view = QTextBrowser()
    view.resize(300, 240)
    view.show()
    return view


def _hit_top(view, text, needle):
    cursor = view.textCursor()
    cursor.setPosition(view.toPlainText().index(needle))
    return view.cursorRect(cursor).top()


# --- the helper ---------------------------------------------------------------------------------

def test_the_first_match_sits_a_third_of_the_way_down():
    view = _view()
    view.setPlainText(PAGE)
    scroll_to_first_match(view, PATTERN)
    _settle()
    height = view.viewport().height()
    assert view.verticalScrollBar().value() > 0
    assert abs(_hit_top(view, PAGE, "אמר רבי") - height // 3) <= view.fontMetrics().height()
    assert view.textCursor().position() == view.toPlainText().index("אמר רבי")
    view.close()


def test_a_match_near_the_top_leaves_the_view_at_the_top():
    view = _view()
    view.setPlainText("אמר רבי\n" + PAGE)
    scroll_to_first_match(view, PATTERN)
    _settle()
    assert view.verticalScrollBar().value() == 0
    view.close()


def _page_with_hit_at(view, wanted):
    """A page whose hit, unscrolled, is on the first line *wanted(top, height, line)* accepts."""
    for lines in range(40):
        text = "\n".join(f"שורה {i}" for i in range(lines)) + "\nוכן אמר רבי יהודה\n" + "\n".join(
            f"סוף {i}" for i in range(80))
        view.setPlainText(text)
        _settle()
        top, height, line = _hit_top(view, text, "אמר רבי"), view.viewport().height(), view.fontMetrics().height()
        if wanted(top, height, line):
            return text
    raise AssertionError("no such line in the view")


def test_a_match_in_the_top_two_thirds_stays_where_it_is():
    view = _view()
    # past the third the helper would bring it to, short of two thirds
    _page_with_hit_at(view, lambda top, height, line: height // 3 + 2 * line < top < height * 2 // 3 - 2 * line)
    scroll_to_first_match(view, PATTERN)
    _settle()
    assert view.verticalScrollBar().value() == 0
    view.close()


def test_a_match_in_sight_in_the_bottom_third_is_brought_up():
    # in sight, but the rest of a long passage would be below the fold
    view = _view()
    text = _page_with_hit_at(view, lambda top, height, line: height * 2 // 3 < top < height - 2 * line)
    scroll_to_first_match(view, PATTERN)
    _settle()
    assert view.verticalScrollBar().value() > 0
    assert abs(_hit_top(view, text, "אמר רבי") - view.viewport().height() // 3) <= view.fontMetrics().height()
    view.close()


@pytest.mark.parametrize("pattern", [None, "", "(unclosed", "(זזזזז)"])
def test_no_match_no_scroll(pattern):
    view = _view()
    view.setPlainText(PAGE)
    scroll_to_first_match(view, pattern)
    _settle()
    assert view.verticalScrollBar().value() == 0
    view.close()


# A page whose pattern first matches inside a longer word, in sight at the top, and whose hit --
# the whole word the search accepted -- is far below.
WORD_PAGE = ("ויאמר משה אל העם\n" + "\n".join(f"שורה {i}" for i in range(120))
             + "\nוענו כולם ואמרו לו אמר רבי יהודה בן בתירא\n" + "\n".join(f"סוף {i}" for i in range(60)))
# The result's snippet as the engine makes it for the hit, the אמר before רבי.
WORD_SNIPPET = SearchEngine._highlight_by_span(None, WORD_PAGE, (WORD_PAGE.index("אמר רבי"),
                                                                WORD_PAGE.index("אמר רבי") + 3))


def test_the_snippet_places_the_hit_past_a_match_inside_a_longer_word():
    view = _view()
    view.setPlainText(WORD_PAGE)
    scroll_to_first_match(view, "(אמר)", WORD_SNIPPET)
    _settle()
    hit = WORD_PAGE.index("אמר רבי")
    assert view.textCursor().position() == hit
    assert abs(_hit_top(view, WORD_PAGE, "אמר רבי") - view.viewport().height() // 3) <= view.fontMetrics().height()
    view.close()


def test_the_snippet_wins_over_the_first_drawn_hit():
    view = _view()
    marked = WORD_PAGE.replace("אמר", "*אמר*")        # every match drawn, the one inside ויאמר first
    view.setHtml(markers_html(marked))
    scroll_to_first_match(view, "(אמר)", WORD_SNIPPET)
    _settle()
    assert view.textCursor().position() == WORD_PAGE.index("אמר רבי")
    view.close()


def test_without_the_snippets_words_the_first_drawn_hit_wins_over_the_pattern():
    # an edition's exact mark on the second occurrence; the pattern finds the first
    text = "אמר רבי בראש הדף\n" + "\n".join(f"שורה {i}" for i in range(120)) + "\nוכן *אמר רבי* יהודה\n"
    view = _view()
    view.setHtml(markers_html(text))
    scroll_to_first_match(view, PATTERN, "words *not* on this page at all here")
    _settle()
    assert view.textCursor().position() == text.replace("*", "").rindex("אמר רבי")
    assert view.verticalScrollBar().value() > 0
    view.close()


def _edition_page(note=False):
    """An edition's page: the snippet's words stand at an earlier occurrence too, and the
    edition's own *note* (drawn red bold) may stand before both."""
    head = "*הערה* " if note else ""
    return (head + WORD_PAGE + "\nוענו כולם ואמרו לו אמר רבי יהודה בן בתירא\n"
            + "\n".join(f"עוד {i}" for i in range(80)))


def _twin_page(join=" ", spaces=" "):
    """An edition's page holding one passage twice: the same words for more than a snippet's
    reach on either side of its אמר. *join* stands before אמר, *spaces* between the earlier
    lines' words."""
    passage = ("ותנו רבנן בברייתא הזאת שנשנתה בבית המדרש הגדול וכן" + join + "אמר"
               + " רבי יהודה בן בתירא משום רבותיו שקיבלו מן הזקנים הראשונים")
    filler = "\n".join(f"עוד{spaces}{i}" for i in range(60))
    return f"{filler}\n{passage}\n{filler}\n{passage}\n{filler}"


@pytest.mark.parametrize("text", [_edition_page(False), _edition_page(True), _twin_page(),
                                  _twin_page(spaces="   "), _twin_page(spaces="\t ").replace("\nעוד", "\n  עוד")],
                         ids=["plain", "a-note-before-it", "a-twin-passage-before-it",
                              "runs-of-spaces-before-it", "tabs-and-opening-spaces-before-it"])
def test_an_exact_mark_wins_over_the_snippet_notes_and_like_passages(text):
    at = text.rindex("אמר רבי")
    marked = text[:at] + "*אמר*" + text[at + 3:]
    view = _view()
    view.setHtml(markers_html(marked))
    scroll_to_first_match(view, None, WORD_SNIPPET, exact=exact_hit_at(text, marked))
    _settle()
    assert view.textCursor().position() == view.toPlainText().rindex("אמר רבי")
    view.close()


def test_an_exact_regex_hit_that_starts_with_a_line_break():
    # Regex '\nאמר(?=[^\n]*יהודה)': the edition marked the second passage's line break and אמר
    text = _twin_page(join="\n")
    at = text.rindex("\nאמר רבי")
    marked = text[:at] + "*\nאמר*" + text[at + 4:]
    view = _view()
    view.setHtml(markers_html(marked))
    scroll_to_first_match(view, None, None, exact=exact_hit_at(text, marked))
    _settle()
    assert view.textCursor().position() == view.toPlainText().rindex("אמר רבי")
    view.close()


def _document_find_last(view, needle):
    cursor, last = view.document().find(needle), None
    while not cursor.isNull():
        last = cursor.selectionStart()
        cursor = view.document().find(needle, cursor)
    return last


@pytest.mark.parametrize("how", ["snippet", "exact"])
def test_a_character_beyond_the_bmp_before_the_hit_counts_two_in_the_document(how):
    # '𐤀' (U+10900) is one Python character and two UTF-16 units, as the document counts
    lines = "\n".join(f"שורה {i} כאן" for i in range(80))
    text = f"𐤀 {lines}\nוכן אמר רבי יהודה בן בתירא\n{lines}"
    at = text.rindex("אמר רבי")
    marked = text[:at] + "*אמר*" + text[at + 3:]
    view = _view()
    view.setHtml(markers_html(marked))
    if how == "exact":
        scroll_to_first_match(view, None, None, exact=exact_hit_at(text, marked))
    else:
        snippet = SearchEngine._highlight_by_span(None, text, (at, at + 3))
        scroll_to_first_match(view, None, snippet)
    _settle()
    assert view.textCursor().position() == _document_find_last(view, "אמר רבי")
    assert view.textCursor().position() == view.toPlainText().rindex("אמר רבי") + 1
    view.close()


def test_the_exact_place_counts_the_characters_a_view_shows_before_it():
    text = "א *הערה* ב\nג  אמר ד"
    at = text.index("אמר")
    assert exact_hit_at(text, text[:at] + "*אמר*" + text[at + 3:]) == (7, "אמר")
    assert exact_hit_at("ג אמר\nרבי ד", "ג *אמר*\n*רבי* ד") == (1, "אמר")     # its first word
    assert exact_hit_at("ג\nאמר", "ג*\nאמר*") == (1, "אמר")                   # after a line break
    assert exact_hit_at(text, None) is None and exact_hit_at(text, text) is None


def test_an_exact_place_whose_text_is_not_there_falls_back_to_the_drawn_hit():
    text = _edition_page(False)
    at = text.rindex("אמר רבי")
    view = _view()
    view.setHtml(markers_html(text[:at] + "*אמר*" + text[at + 3:]))
    scroll_to_first_match(view, None, None, exact=(5, "אמר"))
    _settle()
    assert view.textCursor().position() == at
    view.close()


@pytest.mark.parametrize("snippet", [None, "the page's opening, no mark"], ids=["none", "unmarked"])
def test_without_a_search_a_red_bold_note_does_not_move_the_view(snippet):
    # an edition's own *note*, drawn red bold by the viewer's _htmlify outside any search; a
    # title or shelfmark row's snippet marks no hit
    view = _view()
    view.setHtml(markers_html(PAGE.replace("אמר רבי", "*אמר רבי*")))
    scroll_to_first_match(view, None, snippet)
    _settle()
    assert view.verticalScrollBar().value() == 0
    view.close()


def test_a_title_or_catalogue_rows_snippet_is_no_hit():
    page = PAGE.replace("אמר רבי", "*אמר רבי*")
    title_row = {"snippet": page[:300] + "...", "raw_file_hl": page, "highlight_pattern": None,
                 "metadata_only": False}
    assert result_hit_snippet(title_row) is None
    assert result_hit_snippet({"snippet": "no mark", "raw_file_hl": "a *b* c"}) == "a *b* c"
    assert result_hit_snippet({"snippet": WORD_SNIPPET}) == WORD_SNIPPET
    assert result_hit_snippet(None) is None


def test_a_crossing_rows_hit_is_placed_at_the_page_end():
    page = "\n".join(f"שורה {i}" for i in range(120)) + "\nותני עלה אמר"
    snippet = "שורה 118 ‖ שורה 119 ‖ ותני עלה *אמר ‖ רבי* יוחנן"
    view = _view()
    view.setPlainText(page)
    scroll_to_first_match(view, None, snippet, crossing=True)
    _settle()
    assert view.textCursor().position() == page.rindex("אמר")
    view.close()


def test_a_crossing_span_ending_at_the_joining_newline_is_marked():
    # shared/index_seams.py: the newline that joins two pages belongs to the page before, so a
    # crossing's span on the page it starts on ends one past the page
    page = "ותני עלה אמר"
    host = SimpleNamespace(data={"page_highlights": [{"uid": "u", "span": [len(page) - 3, len(page) + 1]}]})
    assert ResultDialog._manual_highlight_spans(host, "u") == [(len(page) - 3, len(page) + 1)]
    assert mark_hits(page, ResultDialog._manual_highlight_spans(host, "u"), None) == "ותני עלה *אמר*"
    b = SimpleNamespace(browse_highlight_data=[{"uid": "u", "span": [len(page) - 3, len(page) + 1]},
                                               {"uid": "other", "span": [0, 2]}])
    assert browse_hit.spans_on_page(b.browse_highlight_data, "u") == [(len(page) - 3, len(page) + 1)]
    assert mark_hits(page, browse_hit.spans_on_page(b.browse_highlight_data, "u"), None) == "ותני עלה *אמר*"


def test_browse_marks_a_crossing_span_and_the_patterns_matches_together():
    # the pattern matches inside ויאמר רבי near the top; the crossing's part at the page's end
    # is no match of it, and stays marked
    page = "ויאמר רבי שמעון\nותני עלה אמר"
    pattern = "(אמר)[^\\w\u0590-\u05FF']+(רבי)"
    span = [len(page) - 3, len(page) + 1]
    assert mark_hits(page, [span], pattern) == "וי*אמר רבי* שמעון\nותני עלה *אמר*"
    # a span the pattern also matches is marked once; a literal asterisk is neutralized
    page = "א * ב אמר רבי ג"
    at = page.index("אמר")
    assert mark_hits(page, [(at, at + 7)], pattern) == "א   ב *אמר רבי* ג"
    assert mark_hits(page, [(5, 99)], None) == page                       # outside: dropped
    src = inspect.getsource(GenizahGUI.browse_render_page)
    assert "hit_spans = browse_hit.spans_on_page(self.browse_highlight_data, pd.get('uid'))" in src
    assert "page_text = mark_hits(page_text, hit_spans, self.browse_highlight_pattern)" in src


def test_the_first_drawn_hit_is_the_first_red_bold_character():
    view = _view()
    view.setHtml("א <b>ב</b> <span style='color:red;'>ג</span> ד <b style='color:red;'>ה</b> ו")
    assert first_drawn_hit(view.document()) == view.toPlainText().index("ה")
    view.setHtml("<b>ב</b> <span style='color:red;'>ג</span>")
    assert first_drawn_hit(view.document()) is None
    view.close()


def markers_html(text):
    """*text* as the views draw it: escaped, newlines as <br>, ``*...*`` red bold."""
    from desktop.widgets import markers_to_bold_html, text_lines_to_html
    return markers_to_bold_html(text_lines_to_html(text))


# --- the Manuscript Viewer: a version replacing the page's text ---------------------------------

class _Viewer:
    def __init__(self, pattern=PATTERN):
        self.text_ms = _view()
        self.data = {"highlight_pattern": pattern, "uid": "p7"}
        self.current_page_uid = "p7"
        self.find_ms_input = SimpleNamespace(text=lambda: "")
        for name in ("_mark_search_hits", "_rd_display_text", "_rd_display_pgp_text",
                     "_htmlify", "_refresh_find_highlights"):
            setattr(self, name, MethodType(getattr(ResultDialog, name), self))


@pytest.mark.parametrize("display", ["_rd_display_pgp_text", "_rd_display_text"])
def test_the_viewer_scrolls_to_the_hit_in_the_version_now_shown(display):
    viewer = _Viewer()
    getattr(viewer, display)(PAGE)
    _settle()
    assert viewer.text_ms.verticalScrollBar().value() > 0
    assert 0 <= _hit_top(viewer.text_ms, PAGE, "אמר רבי") < viewer.text_ms.viewport().height()
    viewer.text_ms.close()


def test_the_viewer_without_a_search_stays_at_the_top():
    viewer = _Viewer(pattern=None)
    viewer._rd_display_pgp_text(PAGE)
    _settle()
    assert viewer.text_ms.verticalScrollBar().value() == 0
    viewer.text_ms.close()


@pytest.mark.parametrize("note", [False, True], ids=["plain", "a-note-before-it"])
def test_the_viewers_exact_mark_wins_over_the_snippet(note):
    # a scholarly transcription's hit: the edition marks the occurrence it resolved to, a
    # later one with the same words around it; the edition's own *note* may stand before it
    later = _edition_page(note)
    at = later.rindex("אמר רבי")
    viewer = _Viewer(pattern=None)
    viewer.data["snippet"] = WORD_SNIPPET
    viewer._rd_edition_target = SimpleNamespace(marked=lambda text, data, key: text[:at] + "*אמר*" + text[at + 3:],
                                                owns=lambda key: True)
    viewer.rd_version_combo = SimpleNamespace(currentData=lambda: None)
    viewer._rd_page_key = lambda: None
    viewer._rd_display_pgp_text(later)
    _settle()
    assert viewer.text_ms.textCursor().position() == later.replace("*", "").rindex("אמר רבי")
    viewer.text_ms.close()


@pytest.mark.parametrize("display", ["_rd_display_pgp_text", "_rd_display_text"])
def test_the_viewer_scrolls_to_the_hit_its_snippet_places(display):
    viewer = _Viewer(pattern="(אמר)")
    viewer.data["snippet"] = WORD_SNIPPET
    getattr(viewer, display)(WORD_PAGE)
    _settle()
    assert viewer.text_ms.textCursor().position() == WORD_PAGE.index("אמר רבי")
    viewer.text_ms.close()


def test_the_viewer_places_the_hit_by_its_snippet_on_the_hits_own_page_only():
    # a crossing row: on another page ending with the same words, its snippet places nothing
    from desktop.result_dialog import _page_hit
    data = {"snippet": "ותני עלה *אמר ‖ רבי* יוחנן", "cross_page": True,
            "page_highlights": [{"uid": "p7", "span": [9, 13]}, {"uid": "p8", "span": [0, 3]}]}
    host = SimpleNamespace(data=data, current_page_uid="p7")
    assert _page_hit(host) == (data["snippet"], True)
    host.current_page_uid = "p9"
    assert _page_hit(host) == (None, False)
    # no page spans: the page the row was found on, though the row follows the folio shown
    host.data, host.current_page_uid = {"snippet": WORD_SNIPPET, "uid": "p9"}, "p9"
    assert _page_hit(host) == (WORD_SNIPPET, False)
    page_data = {"uid": "p10", "text": "", "full_header": ""}
    ResultDialog._rd_align_data_with_page(SimpleNamespace(data=host.data, current_sys_id="s"), page_data)
    host.current_page_uid = "p10"
    assert host.data["uid"] == "p10" and _page_hit(host) == (None, False)
    host.current_page_uid = "p9"
    assert _page_hit(host) == (WORD_SNIPPET, False)
    host.data = {"snippet": WORD_SNIPPET}                  # no page known: nowhere
    assert _page_hit(host) == (None, False)
    # a scholarly transcription's hit: the folio its target claims
    host.data, host._rd_page_key = {"snippet": WORD_SNIPPET}, lambda: ("s", "v", 3)
    host._rd_edition_target = SimpleNamespace(owns=lambda key: key == ("s", "v", 3))
    assert _page_hit(host) == (WORD_SNIPPET, False)
    host._rd_page_key = lambda: ("s", "v", 4)
    assert _page_hit(host) == (None, False)


def test_the_viewer_marks_its_spans_and_the_pattern_together():
    # page 'ויאמר אמר', next page 'אמר', Exact 'אמר אמר': the crossing's word and the pattern's
    # match inside ויאמר overlap; one pair, the crossing word in it (not `וי*אמר *אמר**`)
    page = "ויאמר אמר"
    pattern = "(אמר)[^\\w\u0590-\u05FF']+(אמר)"
    assert mark_hits(page, [(6, 10)], pattern) == "וי*אמר אמר*"
    src = inspect.getsource(ResultDialog.load_page)
    assert "raw_text = mark_hits(clean_text, manual_spans, pattern_str)" in src
    assert "regex.sub(" not in src


@pytest.mark.parametrize("host_cls, attr, method", [
    (ResultDialog, "_rd_original_marked_text", "_mark_search_hits"),
    (GenizahGUI, "browse_original_marked_text", "_browse_mark_search_hits"),
], ids=["viewer", "browse"])
def test_the_pages_own_marked_copy_keeps_its_crossing_mark_on_a_switch_back(host_cls, attr, method):
    # a pattern match over a line break earlier (its marker escapes text_has_pattern_markers)
    # and a crossing's part at the page's end: re-marking from the pattern would erase the latter
    pattern = "(אמר)[^\\w\u0590-\u05FF']+(רבי)"
    page = "ויאמר\nרבי שמעון\nותני עלה אמר"
    marked = mark_hits(page, [(len(page) - 3, len(page) + 1)], pattern)
    assert marked.endswith("*אמר*")
    host = SimpleNamespace(data={"highlight_pattern": pattern}, browse_highlight_pattern=pattern)
    setattr(host, attr, marked)
    assert getattr(host_cls, method)(host, marked) == marked
    assert getattr(host_cls, method)(host, page) == mark_hits(page, [], pattern)   # another text


def test_load_page_still_scrolls_the_page_it_draws():
    assert ("self._scroll_to_first_highlight(self.text_ms, pattern_str, _page_hit(self))"
            in inspect.getsource(ResultDialog.load_page))
    assert "self._scroll_to_first_highlight(self.text_ms, pattern_str)" in inspect.getsource(ResultDialog.load_local_page)


# --- Browse ------------------------------------------------------------------------------------

SID, OTHER_SID = "990000000010205171", "990000000020205171"


class _Browse:
    def __init__(self, folio=True, pattern=PATTERN):
        self.browse_text = _view()
        self.browse_highlight_pattern = pattern
        self.browse_highlight_data = [{"uid": "u"}]
        self.browse_hit_snippet = None
        self._browse_edition_target = None
        self.browse_original_page_text = ""
        self.browse_find_input = SimpleNamespace(text=lambda: "")
        self.current_browse_sid, self.current_browse_volume_ie, self.current_browse_p = SID, None, 7
        self._browse_hit_folio = folio
        for name in ("_browse_reveal_hit", "_browse_page_key",
                     "_browse_mark_search_hits", "_browse_markers_are_ours",
                     "_browse_display_version_text", "_browse_display_pgp_text"):
            setattr(self, name, MethodType(getattr(GenizahGUI, name), self))

    def _browse_claim_hit_folio(self):
        """What browse_render_page calls (desktop/browse_hit.py)."""
        browse_hit.claim_hit_folio(self, getattr(self, "browse_page_uid", None))

    def _browse_hit_text(self):
        return browse_hit.hit_text(self)

    def show(self, sid, p_num, text=PAGE):
        """What browse_render_page does around the text: the folio's state, the claim, the render."""
        self.current_browse_sid, self.current_browse_p = sid, p_num
        self._browse_claim_hit_folio()
        self.browse_text.verticalScrollBar().setValue(0)
        self._browse_display_version_text(text)
        _settle()
        return self.browse_text.verticalScrollBar().value()


def test_the_folio_a_result_opened_on_scrolls_to_its_hit():
    b = _Browse()
    assert b.show(SID, 7) > 0
    assert b._browse_hit_folio == (SID, None, 7)
    # the edition chosen for it afterwards: the hit in sight again
    b.browse_text.verticalScrollBar().setValue(0)
    b._browse_display_pgp_text(PAGE)
    _settle()
    assert b.browse_text.verticalScrollBar().value() > 0
    b.browse_text.close()


def test_another_folio_keeps_the_marks_and_starts_at_its_top():
    b = _Browse()
    b.show(SID, 7)
    assert b.show(SID, 8) == 0
    assert b.browse_highlight_pattern == PATTERN
    assert "color:#ff0000" in b.browse_text.toHtml().replace(" ", "")   # still marked
    assert b.show(SID, 7) > 0                                           # back on the hit's folio
    b.browse_text.close()


def test_browse_scrolls_to_the_hit_its_snippet_places():
    b = _Browse(pattern="(אמר)")
    b.browse_hit_snippet = WORD_SNIPPET
    b.show(SID, 7, WORD_PAGE)
    assert b.browse_text.textCursor().position() == WORD_PAGE.index("אמר רבי")
    b.browse_text.close()


@pytest.mark.parametrize("note", [False, True], ids=["plain", "a-note-before-it"])
def test_browse_scrolls_to_an_editions_exact_mark_past_its_notes(note):
    text = _edition_page(note)
    at = text.rindex("אמר רבי")
    b = _Browse(pattern=None)
    b.browse_hit_snippet = WORD_SNIPPET
    b.browse_version_combo = SimpleNamespace(currentData=lambda: None)
    b._browse_edition_target = SimpleNamespace(marked=lambda t, data, key: t[:at] + "*אמר*" + t[at + 3:])
    b.current_browse_sid, b.current_browse_p = SID, 7
    b._browse_claim_hit_folio()
    b._browse_display_pgp_text(text)
    _settle()
    assert b.browse_text.textCursor().position() == text.replace("*", "").rindex("אמר רבי")
    b.browse_text.close()


def test_open_result_in_browse_takes_only_a_snippet_that_marks_a_hit():
    src = inspect.getsource(GenizahGUI.open_result_in_browse)
    assert ("self.browse_hit_snippet, self.browse_hit_crossing, self.browse_hit_page_uid"
            " = result_hit(res)") in src


def test_browse_opened_from_a_viewer_on_another_folio_keeps_the_results_hit():
    # a crossing hit on a recto; the viewer turned to the verso, then opened Browse, which
    # draws the recto (an Oxford verso opens there): the hit's own page, with its snippet
    snippet = "ותני עלה *אמר ‖ רבי* יוחנן"
    row = {"snippet": snippet, "cross_page": True, "uid": "recto", "highlight_pattern": "(אמר)",
           "page_highlights": [{"uid": "recto", "span": [9, 13]}, {"uid": "next", "span": [0, 3]}]}
    ResultDialog._rd_align_data_with_page(SimpleNamespace(data=row, current_sys_id="s"),
                                          {"uid": "verso", "text": "", "full_header": ""})
    assert row["uid"] == "verso" and result_hit(row) == (snippet, True, "recto")
    assert result_hit(None) == (None, False, None)
    b = _Browse(pattern="(אמר)")
    b.browse_hit_snippet, b.browse_hit_crossing, b.browse_hit_page_uid = result_hit(row)
    page = "ויאמר רבי שמעון\n" + "\n".join(f"שורה {i}" for i in range(120)) + "\nותני עלה אמר"
    b.browse_original_page_text, b.browse_page_uid = page, "recto"
    b.show(SID, 7, page)
    assert b.browse_text.textCursor().position() == page.rindex("אמר")
    assert b._browse_hit_text() is None                  # a crossing hit: no must_contain
    b.browse_text.close()


@pytest.mark.parametrize("crossing", [False, True], ids=["plain", "crossing"])
def test_browse_uses_the_snippet_and_the_first_match_only_on_the_hits_own_page(crossing):
    # an Oxford verso result that Browse opens on its recto (_browse_load_part): the recto
    # holds the words of the snippet and the pattern's match, but not the hit
    page = WORD_PAGE
    b = _Browse(pattern="(אמר)")
    b.browse_hit_snippet, b.browse_hit_crossing, b.browse_hit_page_uid = WORD_SNIPPET, crossing, "verso"
    b.browse_original_page_text, b.browse_page_uid = page, "recto"
    b.show(SID, 7, page)
    assert b.browse_text.textCursor().position() == page.index("אמר")    # the first hit drawn
    assert b._browse_hit_text() is None                                   # no must_contain
    # the same folio drawn again, now the hit's own page (two volumes sharing a page number)
    b.browse_page_uid = "verso"
    b.show(SID, 7, page)
    if crossing:
        assert b._browse_hit_text() is None
    else:
        assert b.browse_text.textCursor().position() == page.index("אמר רבי")
        assert b._browse_hit_text() == "אמר"
    assert (b.browse_hit_snippet, b.browse_hit_crossing) == (WORD_SNIPPET, crossing)
    b.browse_text.close()


def test_a_scholarly_transcriptions_hit_keeps_its_snippet_on_its_folio():
    b = _Browse()
    b.browse_hit_page_uid, b.browse_page_uid = "fgp:1", "recto"     # an edition row's uid
    b._browse_edition_target = SimpleNamespace(owns=lambda key: True)
    assert browse_hit.on_hit_page(b)
    b._browse_edition_target = None
    assert not browse_hit.on_hit_page(b)
    b.browse_hit_page_uid = None                                    # a row with no page known
    assert browse_hit.on_hit_page(b)
    browse_hit.claim_hit_folio(b, "verso")                          # the page drawn is recorded
    assert b.browse_page_uid == "verso"
    src = inspect.getsource(GenizahGUI.browse_render_page)
    assert "browse_hit.claim_hit_folio(self, pd.get('uid'))" in src


def test_browse_takes_the_snippet_only_on_the_page_the_hit_stands_on():
    # a crossing row the Manuscript Viewer moved on to its second folio, then opened in Browse
    snippet = "ותני עלה *אמר ‖ רבי* יוחנן"
    data = {"snippet": snippet, "cross_page": True, "uid": "p7",
            "page_highlights": [{"uid": "p7", "span": [9, 13]}, {"uid": "p8", "span": [0, 3]}]}
    assert result_page_hit(data, data["uid"]) == (snippet, True)
    ResultDialog._rd_align_data_with_page(SimpleNamespace(data=data, current_sys_id="s"),
                                          {"uid": "p8", "text": "", "full_header": ""})
    assert data["uid"] == "p8" and result_page_hit(data, data["uid"]) == (None, False)
    row = {"snippet": WORD_SNIPPET, "uid": "p3"}               # no page spans: the page it was found on
    assert result_page_hit(row, "p3") == (WORD_SNIPPET, False)
    ResultDialog._rd_align_data_with_page(SimpleNamespace(data=row, current_sys_id="s"),
                                          {"uid": "p4", "text": "", "full_header": ""})
    assert result_page_hit(row, row["uid"]) == (None, False)


def test_the_page_text_shown_is_the_pages_own_while_the_pane_shows_it():
    assert page_text_shown("א  ב\n  ג", "א ב\nג") == "א  ב\n  ג"       # runs of spaces collapsed
    assert page_text_shown("א*ב", "א ב") == "א*ב"                     # a neutralized '*'
    assert page_text_shown("א ב", "תיקון אחר") == "תיקון אחר"           # another text shown
    assert page_text_shown(None, "א") == "א"


def test_the_version_check_keeps_the_marked_copy_with_its_crossing_mark():
    from PyQt6.QtWidgets import QComboBox
    page = "ויאמר  רבי\n  שמעון\nותני עלה אמר"        # runs of spaces the pane collapses
    marked = mark_hits(page, [(len(page) - 3, len(page) + 1)], PATTERN)
    b = _Browse()
    b.browse_original_page_text, b.browse_original_marked_text = page, marked
    b.browse_text.setHtml(markers_html(marked))
    b.corrections_client = SimpleNamespace(is_server_available=lambda force_check: False)
    b.browse_reading_desk_active = False
    b._update_browse_pgp_button = lambda *_: None
    b.browse_version_combo = QComboBox()
    b.btn_b_view_comments = SimpleNamespace(setVisible=lambda *_: None)
    GenizahGUI._check_document_community_status(b)
    assert b.browse_original_page_text == page
    assert GenizahGUI._browse_original_display_text(b) == marked
    assert marked.endswith("*אמר*")
    b.browse_text.close()


def test_browse_places_a_crossing_rows_hit_at_the_page_end():
    page = "\n".join(f"שורה {i}" for i in range(120)) + "\nותני עלה אמר"
    b = _Browse(pattern=None)
    b.browse_hit_snippet = "שורה 118 ‖ שורה 119 ‖ ותני עלה *אמר ‖ רבי* יוחנן"
    b.browse_hit_crossing = True
    b.show(SID, 7, page)
    assert b.browse_text.textCursor().position() == page.rindex("אמר")
    b.browse_text.close()


def test_the_hit_text_is_the_results_hit_not_another_alternatives_match():
    # Variants (אמר|אמד): the pattern's first match is אמר inside ויאמר, the hit is אמד
    page = ("ויאמר משה אל העם\n" + "\n".join(f"שורה {i}" for i in range(80))
            + "\nוענו כולם ואמרו לו אמד רבי יהודה\n" + "\n".join(f"סוף {i}" for i in range(40)))
    at = page.index("אמד")
    b = _Browse(pattern="(אמר|אמד)")
    b.browse_hit_snippet = SearchEngine._highlight_by_span(None, page, (at, at + 3))
    b.browse_original_page_text = page
    b.show(SID, 7, page)
    assert b._browse_hit_text() == "אמד"
    # no snippet that places it: the result's own span on the page drawn
    b.browse_hit_snippet, b.browse_page_uid = None, "p7"
    b.browse_highlight_data = [{"uid": "p6", "span": [0, 5]}, {"uid": "p7", "span": [at, at + 3]}]
    assert b._browse_hit_text() == "אמד"
    b.browse_highlight_data = [{"uid": "p6", "span": [at, at + 3]}]       # another page's span
    assert b._browse_hit_text() == "אמר"                                  # the first match, as before
    b.browse_text.close()


def test_the_hit_text_steers_the_transcription_chooser_on_the_hit_folio_only():
    b = _Browse(pattern="(אמר)")
    b.browse_hit_snippet = WORD_SNIPPET
    b.browse_original_page_text = WORD_PAGE
    b.show(SID, 7, WORD_PAGE)
    assert b._browse_hit_text() == "אמר"
    b.browse_highlight_pattern = "(אמר)[^\\w\u0590-\u05FF']+(רבי)"   # a crossing: no page holds it
    b.browse_original_page_text = "ותני עלה אמר"
    assert b._browse_hit_text() is None
    # ... nor its match inside a longer word, elsewhere on the page
    b.browse_original_page_text = "ויאמר רבי שמעון\nותני עלה אמר"
    b.browse_hit_crossing = True
    assert b._browse_hit_text() is None
    b.browse_hit_crossing = False
    assert b._browse_hit_text() == "אמר רבי"
    b.browse_original_page_text = WORD_PAGE
    b.show(SID, 8, WORD_PAGE)
    assert b._browse_hit_text() is None               # another folio
    b.browse_text.close()
    src = inspect.getsource(GenizahGUI._on_browse_pgp_loaded)
    assert "must_contain=browse_hit.hit_text(self)" in src


def test_another_manuscript_drops_the_search():
    b = _Browse()
    b.browse_hit_snippet, b._browse_edition_target = WORD_SNIPPET, object()
    b.show(SID, 7)
    assert b.show(OTHER_SID, 1) == 0
    assert b.browse_highlight_pattern is None and b.browse_highlight_data == []
    assert b.browse_hit_snippet is None and b._browse_edition_target is None
    assert b._browse_hit_folio is None
    assert "color:#ff0000" not in b.browse_text.toHtml().replace(" ", "")
    b.browse_text.close()


def test_browse_reached_without_a_result_never_scrolls():
    b = _Browse(folio=None, pattern=None)
    assert b.show(SID, 7) == 0
    b.browse_text.close()


def _browse_load_host(**state):
    host = SimpleNamespace(searcher=object(), _show_local_browse_controls=lambda *_a: None,
                           browse_sys_input=SimpleNamespace(text=lambda: ""),
                           browse_shelf_input=SimpleNamespace(text=lambda: ""),
                           browse_fl_input=SimpleNamespace(text=lambda: ""),
                           browse_highlight_pattern=PATTERN, browse_highlight_data=[{"uid": "u"}],
                           browse_hit_snippet=WORD_SNIPPET, _browse_edition_target=object(),
                           _browse_hit_folio=True, **state)
    host.browse_load = MethodType(GenizahGUI.browse_load, host)
    return host


def test_browse_load_keeps_a_results_search_once_and_drops_it_after():
    host = _browse_load_host(_browse_keep_search=True)
    host.browse_load()                       # the load open_result_in_browse asked for
    assert host.browse_highlight_pattern == PATTERN and host._browse_hit_folio is True
    assert host._browse_keep_search is False
    host.browse_load()                       # the reader's own next load (a shelfmark typed)
    assert host.browse_highlight_pattern is None and host.browse_highlight_data == []
    assert host.browse_hit_snippet is None and host._browse_edition_target is None
    assert host._browse_hit_folio is None


def test_browse_load_without_a_result_drops_any_search():
    host = _browse_load_host()
    host.browse_load()
    assert host.browse_highlight_pattern is None and host._browse_hit_folio is None


def test_open_result_in_browse_asks_browse_load_to_keep_the_search():
    src = inspect.getsource(GenizahGUI.open_result_in_browse)
    load = src.rindex("self.browse_load()")
    assert src.index("browse_hit.arm(self)") < load
    shown = []
    info = SimpleNamespace(show_text=lambda: shown.append(1))
    host = SimpleNamespace(browse_highlight_pattern=PATTERN, _browse_edition_target=None, browse_info=info)
    browse_hit.arm(host)
    assert host._browse_keep_search is True and host._browse_hit_folio is True and shown == [1]
    host = SimpleNamespace(browse_highlight_pattern=None, _browse_edition_target=None, browse_info=info)
    browse_hit.arm(host)                     # nothing to scroll to: no folio claimed
    assert host._browse_keep_search is True and host._browse_hit_folio is None and shown == [1]


def test_browse_render_page_claims_before_marking_and_reveals_after_drawing():
    src = inspect.getsource(GenizahGUI.browse_render_page)
    assert (src.index("browse_hit.claim_hit_folio(self, pd.get('uid'))")
            < src.index("mark_hits(page_text, hit_spans, self.browse_highlight_pattern)")
            < src.index("self._browse_display_version_text(page_text)"))
    draws = inspect.getsource(GenizahGUI._browse_display_version_text)
    assert draws.index("apply_line_numbered_text(") < draws.index("self._browse_reveal_hit()")
