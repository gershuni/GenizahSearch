# -*- coding: utf-8 -*-
"""The first search hit brought into sight when a result's text opens (web/first_hit.py).

* ``first_hit_offset`` finds the phrase Browse's link carries, across line breaks, and for a
  parallel's words that are not one unbroken stretch, the earliest run of most of them;
* ``place_hit_anchor`` puts the anchor at that place of the escaped, marked HTML;
* ``reveal_first_hit_js`` in a real browser (Chromium through Playwright, skipped where it is
  missing): it scrolls the text's own box to the anchor, else the first mark, a third of the
  way down; leaves a hit already in sight alone; never scrolls the page; waits for a text drawn
  after it arrives.

The call sites: Quick View's text (``search_results.render_text_section`` and its full-screen
layout) and Browse's (``browse.render_text_content``) -- pinned at the bottom.
"""
from __future__ import annotations

import ast
import html
import inspect

import pytest

from web import first_hit
from web.first_hit import HIT_ANCHOR, first_hit_offset, place_hit_anchor, reveal_first_hit_js
from web.pages import search_results


# --- first_hit_offset -------------------------------------------------------------------------

def test_the_whole_phrase_is_found_after_its_words_alone():
    text = 'אמר לו רבי\nשורה\nוכן אמר רבי יהודה בשם שמואל'
    assert first_hit_offset(text, 'אמר רבי יהודה') == text.index('אמר רבי יהודה')


def test_the_phrase_is_found_across_a_line_break_and_any_spaces():
    text = 'פתיחה\nוכן אמר\n  רבי יהודה'
    assert first_hit_offset(text, 'אמר רבי  יהודה') == text.index('אמר\n')


def test_case_is_ignored():
    assert first_hit_offset('An English Translation', 'english translation') == 3


def test_a_parallel_not_found_whole_takes_the_earliest_longest_run_of_its_words():
    # the phrase as a whole is nowhere; "רבי יהודה בשם" (three words in a row) is, after "רבי יהודה"
    text = 'רבי יהודה אומר\nשורה\nאמר רבי יהודה בשם\nרבי יהודה'
    assert first_hit_offset(text, 'אמר רבי יהודה בשם שמואל') == text.index('אמר רבי יהודה בשם')
    # two words in a row is still a run; the earliest pair wins
    assert first_hit_offset('א ב ג\nד ה', 'ז ה ד ה ב ג') == 'א ב ג\nד ה'.index('ב ג')


def test_a_long_phrase_found_whole_wins_over_an_earlier_run_of_its_first_words():
    words = [f'w{i}' for i in range(30)]
    text = ' '.join(words[:24]) + ' other\n' + ' '.join(words)
    assert first_hit_offset(text, ' '.join(words)) == text.index('\n') + 1


def test_the_phrase_as_a_whole_word_wins_over_one_inside_a_longer_word():
    text = 'ויאמר משה\nאמר רבי'
    assert first_hit_offset(text, 'אמר') == text.index('\n') + 1
    assert first_hit_offset('ויאמר משה', 'אמר') == 2      # inside a word only: there


def test_a_run_of_words_inside_longer_words_is_no_anchor():
    # the run 'אמר רבי' stands only inside 'ויאמר רבינו': Browse marks each word where it stands
    # whole, lines below, so no anchor there
    text = 'ויאמר רבינו שלום\n' + '\n'.join(f'line {i}' for i in range(30)) + '\nאמר משה\nרבי יהודה'
    assert first_hit_offset(text, 'אמר רבי יהודה') == text.index('רבי יהודה')


def test_a_run_of_marks_is_no_anchor():
    # '. . .' stands earlier; Browse marks only the words, far below
    text = 'פתיחה . . . ועוד\n' + '\n'.join(f'line {i}' for i in range(30)) + '\nרבי יהודה אמר'
    assert first_hit_offset(text, 'אמר . . . רבי יהודה') == text.index('רבי יהודה')


def test_one_word_of_a_long_phrase_is_no_hit():
    assert first_hit_offset('של ושל שלום', 'של מלך גדול') is None


def test_a_one_word_phrase_is_its_first_occurrence():
    assert first_hit_offset('שלום עליכם שלום', 'שלום') == 0


@pytest.mark.parametrize('text, phrase', [('', 'x'), ('text', ''), ('text', None), ('text', '   '),
                                          ('abc', 'xyz')])
def test_nothing_to_find(text, phrase):
    assert first_hit_offset(text, phrase) is None


def test_regex_characters_in_the_phrase_are_literal():
    assert first_hit_offset('a (b) [c]', '(b) [c]') == 2
    assert first_hit_offset('a.b', 'a*b') is None


# --- place_hit_anchor -------------------------------------------------------------------------

def _marked(text, words):
    """Browse's highlight_text: escape, then every word in a highlight-term span."""
    out = html.escape(text)
    for w in words:
        out = out.replace(html.escape(w), f'<span class="highlight-term">{html.escape(w)}</span>')
    return out


def test_the_anchor_lands_at_the_raw_offset_past_tags_and_entities():
    text = 'a "q" & <b>\nאמר רבי'
    marked = _marked(text, ['אמר', 'רבי'])
    out = place_hit_anchor(marked, text.index('אמר'))
    assert out.replace(HIT_ANCHOR, '') == marked
    before = out[:out.index(HIT_ANCHOR)]
    # everything before the anchor is the text before the phrase, escaped and marked
    assert html.unescape(before.replace('<span class="highlight-term">', '').replace('</span>', '')) \
        == text[:text.index('אמר')]


def test_the_anchor_stands_at_the_start_of_a_line_on_that_line():
    text = 'שורה\nאמר'
    out = place_hit_anchor(html.escape(text), 5)
    assert out.split('\n')[1].startswith(HIT_ANCHOR)


@pytest.mark.parametrize('offset', [None, -1, 99])
def test_no_place_no_anchor(offset):
    assert place_hit_anchor('abc', offset) == 'abc'


def test_the_anchor_survives_the_line_numbered_render():
    from web.components.typography import render_line_numbered_html
    text = 'שורה ראשונה\nוכן אמר רבי'
    marked = place_hit_anchor(_marked(text, ['אמר', 'רבי']), first_hit_offset(text, 'אמר רבי'))
    for numbered in (True, False):
        out = render_line_numbered_html(text=text, highlight_html=marked, show_line_numbers=numbered)
        assert out.count(HIT_ANCHOR) == 1
        if numbered:   # on the second line's row, not a row of its own
            assert out.count('line-numbered-body-row') == 2


# --- the JavaScript in a real browser ---------------------------------------------------------

_LINES = 60


def _page_html(body_lines, *, box_height=200, positioned=True, opening=False):
    """The text in a box of its own: positioned, as Quasar's scroll area is (the hit's place is
    read from the layout), or not (from the screen). *opening*: inside a dialog that is still
    at ``scale(0)``, as Quasar's opens, until the test lets it grow."""
    rows = ''.join(f'<div class="row" style="height:20px">{line}</div>' for line in body_lines)
    position = 'position:relative; ' if positioned else ''
    dialog = ' id="dialog" style="transform:scale(0)"' if opening else ''
    return f"""<!doctype html><html><head><meta charset="utf-8"></head><body style="margin:0"><div{dialog}>
<div id="c7"><div id="box" style="{position}height:{box_height}px; overflow-y:auto">{rows}</div></div>
</div></body></html>"""


def _lines(**at):
    lines = [f'line {i}' for i in range(_LINES)]
    for i, markup in at.items():
        lines[int(i[1:])] = markup
    return lines


@pytest.fixture(scope='module')
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        yield chromium
        chromium.close()


def _run(browser, content, *, wait_ms=700, before=None):
    page = browser.new_page(viewport={'width': 800, 'height': 600})
    page.set_content(content)
    if before:
        page.evaluate(before)
    page.evaluate(reveal_first_hit_js(7))
    page.wait_for_timeout(wait_ms)
    return page


def _hit_top_in_box(page, selector):
    return page.evaluate(f"""() => {{
        const box = document.getElementById('box'), hit = document.querySelector('{selector}');
        return hit.getBoundingClientRect().top - box.getBoundingClientRect().top; }}""")


BOX = pytest.mark.parametrize('positioned', [True, False], ids=['layout', 'screen'])


@BOX
def test_the_first_mark_is_scrolled_to_a_third_of_the_box(browser, positioned):
    page = _run(browser, _page_html(_lines(l40='<mark class="highlight-match">hit</mark>',
                                           l50='<mark class="highlight-match">later</mark>'),
                                    positioned=positioned))
    assert page.evaluate("document.getElementById('box').scrollTop") > 0
    top = _hit_top_in_box(page, '.highlight-match')
    assert abs(top - 200 / 3) < 21, top
    assert page.evaluate('window.scrollY') == 0
    page.close()


@BOX
def test_the_anchor_wins_over_an_earlier_mark(browser, positioned):
    page = _run(browser, _page_html(_lines(
        l30='<span class="highlight-term">word</span> alone',
        l45=f'{HIT_ANCHOR}<span class="highlight-term">word</span> and the rest'), positioned=positioned))
    top = _hit_top_in_box(page, f'[{first_hit.HIT_ANCHOR_ATTR}]')
    assert abs(top - 200 / 3) < 21, top
    page.close()


@BOX
def test_a_hit_already_in_sight_is_left_alone(browser, positioned):
    page = _run(browser, _page_html(_lines(l5='<mark class="highlight-match">hit</mark>'), positioned=positioned))
    assert page.evaluate("document.getElementById('box').scrollTop") == 0
    page.close()


@BOX
def test_a_hit_in_sight_in_the_bottom_third_is_brought_up(browser, positioned):
    # rows 8 of a 200px box: in sight at 160-180px, the passage it starts below the fold
    page = _run(browser, _page_html(_lines(l8='<mark class="highlight-match">hit</mark>'), positioned=positioned))
    assert page.evaluate("document.getElementById('box').scrollTop") > 0
    top = _hit_top_in_box(page, '.highlight-match')
    assert abs(top - 200 / 3) < 21, top
    page.close()


@BOX
def test_a_dialog_opening_from_nothing_still_scrolls(browser, positioned):
    # Quasar's dialog grows from scale(0): while it does, every size on screen in it is zero
    page = browser.new_page(viewport={'width': 800, 'height': 600})
    page.set_content(_page_html(_lines(l40='<mark class="highlight-match">hit</mark>'),
                                positioned=positioned, opening=True))
    page.evaluate(reveal_first_hit_js(7))
    page.wait_for_timeout(500)
    if positioned:
        # Quasar's scroll area is positioned: the place is read from the layout, so the text
        # is in place while the dialog is still growing (it took ~3.5 s, past the looking)
        scrolled, wanted = page.evaluate("""(() => { const box = document.getElementById('box');
            return [box.scrollTop, box.querySelector('.highlight-match').offsetTop - box.clientHeight / 3]; })()""")
        assert abs(scrolled - wanted) < 2, (scrolled, wanted)
    page.evaluate("document.getElementById('dialog').style.transform = 'none'")
    page.wait_for_timeout(700)
    top = _hit_top_in_box(page, '.highlight-match')
    assert abs(top - 200 / 3) < 21, top
    page.close()


@pytest.mark.parametrize('scroller', ['html', 'body'])
def test_the_page_itself_is_never_scrolled(browser, scroller):
    # the text does not scroll in a box of its own (a phone): the page would have to move, the
    # page's own element scrolling it (overflow-y: auto on <html> or <body>)
    content = _page_html(_lines(l50='<mark class="highlight-match">hit</mark>'), box_height=5000)
    content = content.replace('overflow-y:auto', 'overflow-y:visible')
    if scroller == 'html':
        content = content.replace('<html>', '<html style="overflow-y:auto">')
    else:
        content = content.replace('<body style="margin:0">',
                                  '<body style="margin:0; height:100vh; overflow-y:auto">')
    page = _run(browser, content)
    assert page.evaluate('window.scrollY + document.documentElement.scrollTop + document.body.scrollTop') == 0
    page.close()


def test_a_text_drawn_after_the_script_arrives_is_still_found(browser):
    page = browser.new_page(viewport={'width': 800, 'height': 600})
    page.set_content('<!doctype html><html><body><div id="c7"></div></body></html>')
    page.evaluate(reveal_first_hit_js(7))
    page.wait_for_timeout(300)
    rows = ''.join(f'<div style="height:20px">line {i}</div>' for i in range(40))
    page.evaluate("""rows => { document.getElementById('c7').innerHTML =
        '<div id="box" style="height:200px; overflow-y:auto">' + rows +
        '<div style="height:20px"><mark class="highlight-match">hit</mark></div>' + rows + '</div>'; }""", rows)
    page.wait_for_timeout(700)
    assert page.evaluate("document.getElementById('box').scrollTop") > 0
    page.close()


def test_the_reader_scrolling_meanwhile_is_not_undone(browser):
    page = browser.new_page(viewport={'width': 800, 'height': 600})
    page.set_content(_page_html(_lines(l40='<mark class="highlight-match">hit</mark>')))
    page.evaluate(reveal_first_hit_js(7))
    page.wait_for_timeout(150)                       # placed once; the second look is at 400 ms
    page.evaluate("document.getElementById('box').scrollTop = 0")
    page.wait_for_timeout(600)
    assert page.evaluate("document.getElementById('box').scrollTop") == 0
    page.close()


def test_a_text_not_shown_is_scrolled_when_it_first_is(browser):
    # a phone's Quick View on its Image tab: the text is display:none past every retry
    page = _run(browser, _page_html(_lines(l40='<mark class="highlight-match">hit</mark>')),
                wait_ms=3500, before="document.getElementById('c7').parentElement.style.display = 'none'")
    assert page.evaluate("document.getElementById('box').scrollTop") == 0
    page.evaluate("document.getElementById('c7').parentElement.style.display = 'block'")
    page.wait_for_timeout(300)
    assert page.evaluate("document.getElementById('box').scrollTop") > 0
    assert abs(_hit_top_in_box(page, '.highlight-match') - 200 / 3) <= 20
    page.close()


def test_no_hit_no_scroll_and_no_error(browser):
    page = browser.new_page()
    errors = []
    page.on('pageerror', lambda e: errors.append(str(e)))
    page.set_content(_page_html(_lines()))
    page.evaluate(reveal_first_hit_js(7))
    page.wait_for_timeout(300)
    assert page.evaluate("document.getElementById('box').scrollTop") == 0
    assert errors == []
    page.close()


# --- the call sites ---------------------------------------------------------------------------

def test_quick_view_sends_it_only_for_a_text_with_a_match():
    sent = []
    element = type('E', (), {'id': 12, 'client': type('C', (), {'run_javascript': lambda self, js: sent.append(js)})()})()
    search_results._reveal_first_match(element, search_results._apply_highlight_marks('a b c', ['b']))
    search_results._reveal_first_match(element, search_results._apply_highlight_marks('a b c', []))
    search_results._reveal_first_match(element, '')
    assert sent == [reveal_first_hit_js(12)]


def _nested_function(module, outer, name):
    tree = ast.parse(inspect.getsource(module))
    host = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == outer)
    return next(n for n in ast.walk(host) if isinstance(n, ast.FunctionDef) and n.name == name)


def test_quick_view_reveals_after_every_draw_of_its_text_and_in_full_screen():
    section = ast.unparse(_nested_function(search_results, 'open_advanced_dialog', 'render_text_section'))
    assert section.rstrip().endswith('_reveal_first_match(text_content_container, html_to_render)')
    content = ast.unparse(_nested_function(search_results, 'open_advanced_dialog', 'render_content'))
    assert '_reveal_first_match(_fs_text, text_html)' in content


def test_browse_reveals_a_new_text_but_not_a_line_number_toggle():
    from web.pages import browse
    page_fn = ast.unparse(_nested_function(browse, 'create_browse_page', 'render_text_content'))
    assert page_fn.count('_reveal_first_hit(text_html)') == 2       # in place, and drawn anew
    src = inspect.getsource(browse.create_browse_page)
    assert 'render_text_content(new_text, reveal=True)' in src                       # another version
    assert 'render_text_content(page.text if page.text else None, reveal=True)' in src  # the page
    assert "render_text_content(current_text['value'])" in src                       # line numbers: no
    reveal = ast.unparse(_nested_function(browse, 'create_browse_page', '_reveal_first_hit'))
    assert '_search_scope_phrase(page)' in reveal and 'on_target_folio(state, page)' in reveal
    # the folio claims the search whether or not its text shows a mark: nothing returns early
    fn = _nested_function(browse, 'create_browse_page', '_reveal_first_hit')
    assert not any(isinstance(n, ast.Return) for n in ast.walk(fn))
    code = reveal[reveal.index('on_hit_folio'):]
    assert code.index('_search_scope_phrase(page)') < code.index('class="highlight-term"')
    text_html = ast.unparse(_nested_function(browse, 'create_browse_page', '_text_html'))
    assert 'place_hit_anchor(highlight_text(text), first_hit_offset(text, state.highlight_terms))' in text_html
