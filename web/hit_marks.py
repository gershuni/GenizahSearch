"""A search hit marked in a page's text: Quick View (web/pages/search_results.py) and Browse
(web/pages/browse.py).

The hit is known two ways. A search result carries its search's own pattern (the row's
``highlight_pattern``, which the desktop marks with), and its snippet carries the text the
search matched between ``*...*``. Browse gets only that text, the ``?highlight=`` phrase.

A snippet shows a line break inside a hit as ``‖`` (SearchEngine.highlight), where the page
has a newline, so a matched stretch is looked for word by word across any whitespace: looked
for literally, a hit over a line break was never marked.

Marks go into escaped text, each closed and reopened at a line break, so every row of the
line-numbered grid (web/components/typography.py) has balanced tags. Pure functions.
"""
from __future__ import annotations

import html
import re
from typing import Iterable, Optional

from shared.new_readings import merge_spans, pointed_spans, with_pointed  # noqa: F401 (first_hit, search_results)
from shared.search_regex import SearchBudgetExceeded, compile as compile_search_regex, search_budget

#: How a snippet shows a line break inside a hit.
LINE_BREAK_SIGN = '‖'


def phrase_regex(phrases: Iterable[str], flags: int = 0) -> Optional[re.Pattern]:
    """One pattern for every phrase in *phrases*, longest first: its words in order, across
    any whitespace (a line break included). None without a word."""
    sources = {}
    for phrase in phrases or ():
        words = (phrase or '').replace(LINE_BREAK_SIGN, ' ').split()
        if words:
            sources[' '.join(words)] = r'\s+'.join(re.escape(w) for w in words)
    if not sources:
        return None
    ordered = sorted(sources, key=lambda p: (-len(p), p))
    return re.compile('|'.join(sources[p] for p in ordered), flags)


def phrase_spans(text: str, phrases: Iterable[str], flags: int = 0) -> list:
    """(start, end) of every occurrence of a phrase in *text* (``phrase_regex``), overlapping
    ones too: in ``ויאמר אמר אמר`` the whole-word ``אמר אמר`` starts inside the first match."""
    rx = phrase_regex(phrases, flags) if text else None
    spans, pos = [], 0
    while rx is not None and (m := rx.search(text, pos)):
        if m.end() > m.start():
            spans.append(m.span())
        pos = m.start() + 1
    return spans


def pattern_spans(text: str, pattern: Optional[str]) -> list:
    """(start, end) of every match of a search's own *pattern* in *text*, as the desktop marks
    them (desktop/widgets::mark_pattern_hits); [] without a pattern, when it does not
    compile, or when matching runs past a quarter of a second."""
    if not text or not pattern:
        return []
    flags = re.IGNORECASE
    if '\\n' in pattern or pattern.startswith('^') or '^\\' in pattern:
        flags |= re.MULTILINE
    spans = []

    def _keep(m):
        if m.end() > m.start():
            spans.append(m.span())
        return m.group(0)
    try:
        with search_budget(seconds=0.25):
            compile_search_regex(pattern, flags).sub(_keep, text)
    except (SearchBudgetExceeded, re.error):
        return []
    return spans


def marked_html(text: str, spans, tag: str = 'mark', css_class: str = 'highlight-match') -> str:
    """*text* HTML-escaped, each of *spans* (in order, not overlapping) in a ``<tag
    class=css_class>``, closed and reopened at every newline. Newlines stay newlines."""
    if not text:
        return ''
    opening, closing = f'<{tag} class="{css_class}">', f'</{tag}>'
    out, pos = [], 0
    for start, end in spans or ():
        if start < pos or end <= start:
            continue
        out.append(html.escape(text[pos:start]))
        out.append('\n'.join(opening + html.escape(part) + closing if part else ''
                             for part in text[start:end].split('\n')))
        pos = end
    out.append(html.escape(text[pos:]))
    return ''.join(out)


def marked_lines(text: str, spans, most: int = 4) -> list:
    """``[(the line's number, its HTML with the spans marked), ...]``: the first *most* lines of *text* that have
    one of *spans* (in order, not overlapping). Numbered as the text itself is (typography.py): every line counts."""
    out, at = [], 0
    for number, line in enumerate(text.split('\n'), 1):
        end = at + len(line)
        here = [(max(a, at) - at, min(b, end) - at) for a, b in spans if a < end and b > at]
        if here:
            out.append((number, marked_html(line, here)))
        at = end + 1
    return out[:most]


def whole_word_spans(text: str, spans) -> list:
    """The *spans* that are whole words, by the search's own test (Exact, Variants and Fuzzy
    accept only those: search_engine._whole_word_span)."""
    from shared.search_engine import _whole_word_span  # noqa: PLC0415 -- the engine is heavy
    return [s for s in spans if _whole_word_span(text, s[0], s[1])]


def whole_words_first(text: str, spans) -> list:
    """The *spans* that are whole words; all of them when none is. A phrase found inside a
    longer word -- `אמר` in `ויאמר` -- is not the hit where it also stands alone."""
    return whole_word_spans(text, spans) or list(spans)


def phrase_marked_html(text: str, phrase: Optional[str]) -> str:
    """Browse's text: escaped, the ``?highlight=`` *phrase* marked ``highlight-term`` where it
    stands whole, in any case, across any whitespace (a hit over a line break included), as
    a whole word where it stands so anywhere (``whole_words_first``).

    Where it does not -- a parallel's words in another order, another version's spelling --
    each of its words apart, as Browse always did: better than nothing. Punctuation alone is
    not a word to mark there (a phrase's '.' marked every full stop on the page)."""
    if not text:
        return ''
    spans = whole_words_first(text, with_pointed(
        text, phrase_spans(text, [phrase or ''], re.IGNORECASE), [phrase or '']))
    if not spans:
        words = {w for w in (phrase or '').replace(LINE_BREAK_SIGN, ' ').split()
                 if any(c.isalnum() for c in w)}
        spans = merge_spans(span for word in words
                            for span in whole_words_first(text, phrase_spans(text, [word], re.IGNORECASE)))
    return marked_html(text, spans, 'span', 'highlight-term')
