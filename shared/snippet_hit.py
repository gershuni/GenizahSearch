"""Where in a page's text the hit a search result's snippet marks stands.

A result's snippet (``SearchEngine._highlight_by_span``) is the searched text around the hit,
up to 60 characters each side, the hit between ``*...*`` and each newline shown as ``‖``. The
search's own pattern finds more than the hit: Exact, Variants and Fuzzy accept only a
whole-word match, so the pattern for ``אמר`` also matches inside ``ויאמר`` lines before the word
the search found, and a search at the start of a line accepts only a match there. The
snippet's words around the hit pin down the hit itself: its first mark on the page is not
always it.

The words are looked for as the snippet shows them: a line break where it shows ``‖`` and
none where it does not, and the hit starting and ending where the snippet does -- beside a
space, a line break or a mark (``.``, ``[``), or inside a word where the snippet's hit touches
its neighbours (a Regex search's). A line break beside the hit is kept even where the words on
that side are not looked for, and a hit at the end of the searched text stands at the end of
this one. Both sides first, then either alone.

A hit that runs on to the next page (*crossing*: a row whose match crosses a page's end, shown
as the page it starts on) stands on this page only as far as the page goes: the page ends with
the snippet's text from its last line break before the hit (its whole line, the page's own)
and as much of the hit as stands before a line break in it -- compared once from the page's end,
however long the hit. Only for such a row, and first: on any other, a page that happens to end with
the hit's first word is not the hit.

None when the snippet's words are not in the text: another version's text, another page, a
snippet without a mark. A ``*`` on the page is read as the space the snippet shows it as.
The callers then fall back to the first mark they drew. Used by the
website's Quick View (``web/pages/search_results.py``) and the desktop's text views
(``desktop/widgets::scroll_to_first_match``).
"""
from __future__ import annotations

import re
from typing import Optional

#: How a snippet shows a line break (SearchEngine._highlight_pair).
LINE_BREAK_SIGN = '‖'
#: The marked stretch of a snippet.
_MARKED_RE = re.compile(r'\*([^*]*)\*')
#: The words each side of the hit looked for with it.
_CONTEXT_WORDS = 8
#: The characters of context each side of the hit (SearchEngine._highlight_by_span): a side
#: shorter than this reaches the text's edge, so its outermost word is whole.
_WINDOW = 60
#: The run of spaces, line breaks and ‖ signs between two words of a snippet.
_GAP_RE = re.compile(rf'[\s{LINE_BREAK_SIGN}]*')
_CONTEXT_REACH = 4 * _WINDOW          # the most of the snippet's text before a crossing hit read
#: A word of a snippet, and the gap after it.
_TOKEN_RE = re.compile(r'(\S+)(\s*)')
_LINE_GAP = r'[^\S\n]*\n\s*'     # a gap holding a line break
_SPACE_GAP = r'[^\S\n]+'         # a gap within a line


def _breaks(gap: str) -> bool:
    """Does a gap of a snippet hold a line break: the table's sign, or the file snippet's own."""
    return LINE_BREAK_SIGN in gap or '\n' in gap


def _tokens(text: str) -> list:
    """(word, the gap after it holds a line break) for each word of a piece of a snippet."""
    text = _MARKED_RE.sub(r'\1', text)
    out = []
    for m in _TOKEN_RE.finditer(text):
        if m.group(1) == LINE_BREAK_SIGN:
            if out:
                out[-1] = (out[-1][0], True)
            continue
        out.append((m.group(1), _breaks(m.group(2))))
    return out


def _source(tokens) -> str:
    """The words of *tokens* in a row, each gap as the snippet shows it."""
    parts = []
    for i, (word, breaks) in enumerate(tokens):
        parts.append(re.escape(word))
        if i < len(tokens) - 1:
            parts.append(_LINE_GAP if breaks else _SPACE_GAP)
    return ''.join(parts)


def _gap(run: str) -> Optional[str]:
    """How the gap *run* (the snippet's whitespace beside the hit) is looked for: a line break,
    a space, or None where there is none -- the hit touches the character beside it."""
    if not run:
        return None
    return _LINE_GAP if _breaks(run) else _SPACE_GAP


def _end_gap(text: str) -> str:
    """The run of whitespace and ‖ signs *text* ends with, read back from its end (a search for
    it from the start tries every position of a long run: quadratic)."""
    i = len(text)
    while i and (text[i - 1].isspace() or text[i - 1] == LINE_BREAK_SIGN):
        i -= 1
    return text[i:]


def snippet_marks_hit(snippet: Optional[str]) -> bool:
    """Does *snippet* mark a hit (``*...*``)? A title or catalogue row's snippet is the page's
    opening, unmarked."""
    return bool(snippet and _MARKED_RE.search(snippet))


def snippet_hit_span(text: Optional[str], snippet: Optional[str],
                     crossing: bool = False) -> Optional[tuple]:
    """(start, end) in *text* of the hit *snippet* marks, found by the words around it; None
    when they are not there. *crossing*: the row's hit runs on to the next page."""
    if not text or not snippet:
        return None
    m = _MARKED_RE.search(snippet)
    if not m:
        return None
    before, hit, after = snippet[:m.start()], m.group(1), snippet[m.end():]
    hit_tokens = _tokens(hit)
    if not hit_tokens:
        return None
    # The window's outermost words may be cut in two: they are left out, unless the window
    # reaches the searched text's edge (a ‖ stands for one newline).
    whole_before = len(before.replace(f' {LINE_BREAK_SIGN} ', '\n')) < _WINDOW
    if crossing:
        # Its first word whole where the window reached the text's start or began at a space.
        span = _crossing_span(text, before, hit, whole_before or before[:1].isspace()
                              or before[:1] == LINE_BREAK_SIGN)
        if span:
            return span
    whole_after = len(after.replace(f' {LINE_BREAK_SIGN} ', '\n')) < _WINDOW
    before_tokens = _tokens(before)[0 if whole_before else 1:][-_CONTEXT_WORDS:]
    after_all = _tokens(after)
    after_all = after_all[:len(after_all) if whole_after else -1]
    after_tokens = after_all[:_CONTEXT_WORDS]
    # The snippet's whitespace right beside the hit's words, and nothing further: a line break
    # the hit itself starts or ends with (a Regex hit's) included.
    lead = _GAP_RE.match(hit).group()
    trail = _end_gap(hit)
    gap_before = _gap(_end_gap(before + lead))
    gap_after = _gap(_GAP_RE.match(trail + after).group())
    hit_source = f'({_source(hit_tokens)})'
    # The hit starts and ends a word where the snippet's does: beside a gap or the searched
    # text's edge. Where a side's words are not looked for, what stands right beside the hit
    # there still does: a line break, or the mark it touches (`.`, `]`, a Regex hit's letter).
    # A hit at the end of the searched text (the snippet's window reached it, its words all
    # looked for) stands at the end of this one -- the last of like occurrences.
    word_start = r'(?<!\S)' if gap_before or not before else ''
    word_end = r'(?!\S)' if gap_after or not after else ''
    if gap_before == _LINE_GAP:
        beside_start = r'(?m:^)[^\S\n]*'
    else:
        beside_start = f'(?<={re.escape(before[-1])})' if gap_before is None and before else ''
    if gap_after == _LINE_GAP:
        beside_end = r'(?=[^\S\n]*(?m:$))'
    else:
        beside_end = f'(?={re.escape(after[0])})' if gap_after is None and after else ''
    text_end = r'\s*\Z'
    ends_text = whole_after and len(after_all) <= _CONTEXT_WORDS
    # The snippet shows the page's own `*` as a space (SearchEngine._highlight_by_span): read
    # it so here too, one for one, so the offsets found are the page's.
    searched = text.replace('*', ' ')

    def _find(with_before, with_after):
        source = word_start + hit_source + word_end
        if with_before:
            source = _source(before_tokens) + (gap_before or '') + source
        else:
            source = beside_start + source
        if with_after:
            source += (gap_after or '') + _source(after_tokens)
        else:
            source += beside_end
        if ends_text and (with_after or not after_tokens):
            source += f'(?={text_end})'
        found = re.search(source, searched, re.IGNORECASE)
        return found.span(1) if found else None

    sides = [(True, True)] if before_tokens and after_tokens else []
    sides += [(True, False)] if before_tokens else []
    sides += [(False, True)] if after_tokens else []
    if not before_tokens and not after_tokens and (beside_start or beside_end or ends_text):
        sides.append((False, False))
    for with_before, with_after in sides:
        span = _find(with_before, with_after)
        if span:
            return span
    return None


def _squeezed(text: str) -> tuple:
    """*text* with each run of whitespace, ‖ signs and ``*`` (the snippet's own neutralizing)
    as one space; and for each character, whether it is a space whose run held a line break."""
    chars, breaks = [], []
    for m in re.finditer(rf'[\s{LINE_BREAK_SIGN}*]+|[^\s{LINE_BREAK_SIGN}*]+', text):
        run = m.group()
        if run[0].isspace() or run[0] in (LINE_BREAK_SIGN, '*'):
            chars.append(' ')
            breaks.append(_breaks(run))
        else:
            chars.append(run)
            breaks.extend([False] * len(run))
    return ''.join(chars), breaks


def _crossing_span(text: str, before: str, hit: str, first_whole: bool) -> Optional[tuple]:
    """Where a crossing hit stands on the page it starts on: at the page's end, as much of the
    hit as the page ends with, up to a line break the snippet shows inside the hit (the newline
    that joins the pages). After as many of the snippet's words before the hit as the page
    holds -- the snippet may reach back into the page before, and a page may end with the
    hit's opening words more than once -- the last of them its text from its last line break
    before the hit (a version whose earlier lines differ), at a line start there as in the
    snippet. Each try starts a word on the page, as its words do in the snippet, but the
    snippet's first word where its window may have cut it (not *first_whole*). Spaces and line
    breaks count as one space, and a ``*`` as a space (the snippet shows the page's own so).
    The longest such end is found by the prefix function (Knuth-Morris-Pratt): linear in the
    hit and the page, once for each word before it."""
    # A line break the hit itself starts with (a Regex hit's) stands before it.
    lead = _GAP_RE.match(hit).group()
    before, hit = before + lead, hit[len(lead):]
    hit_chars, hit_breaks = _squeezed(hit)
    last = len(hit_chars.rstrip())
    hit_chars, hit_breaks = hit_chars[:last], hit_breaks[:last]
    end = len(text)
    while end and (text[end - 1].isspace() or text[end - 1] == '*'):
        end -= 1
    page = text[:end]
    if not page or not hit_chars:
        return None
    # The snippet's last line break before the hit, found from the end (a split tries every
    # position of a long run of spaces).
    cut = max(before.rfind('\n'), before.rfind(LINE_BREAK_SIGN))
    context = _squeezed(before)[0].lstrip()
    first_whole = first_whole and len(context) <= _CONTEXT_REACH
    context = context[-_CONTEXT_REACH:]
    head = _squeezed(before[cut + 1:])[0].lstrip()
    # A line starts where the snippet's last line does, unless that is beyond the text read.
    at_line_start = cut >= 0 and len(head) <= _CONTEXT_REACH
    head = head[-_CONTEXT_REACH:]
    boundary = len(context) - len(head)    # where the last line starts, in *context*
    tail, where = _squeezed_tail(page, len(context) + len(hit_chars))
    starts = [j for j in range(boundary) if j == 0 or context[j - 1] == ' ']
    for j in starts + [boundary]:
        words = context[j:]
        want = words + hit_chars
        breaks = [False] * len(words) + hit_breaks
        keep = len(words)                  # the hit starts here in *want*
        line_at = keep - len(head) if at_line_start else None   # a line starts here
        prefix = _prefix_function(want)
        q = 0                              # the longest prefix of *want* the tail ends with
        for char in tail:
            while q and (q == len(want) or want[q] != char):
                q = prefix[q - 1]
            if q < len(want) and want[q] == char:
                q += 1
        if q == len(want):                 # the whole hit on this page: it does not cross here
            q = prefix[q - 1]
        while q > keep:
            start = len(tail) - q
            # The context starts a word on the page as in the snippet (`לך` is not the end
            # of `מלך`), unless the window may have cut its first word.
            if (breaks[q] and (line_at is None or _line_starts(page, where[start + line_at]))
                    and ((j == 0 and not first_whole) or _starts_word(page, where[start]))):
                return where[start + keep], len(page)
            q = prefix[q - 1]
    return None


def _starts_word(page: str, at: int) -> bool:
    """Does a word of *page* start at *at* (after a space, a ``*`` or the page's start)?"""
    return at == 0 or page[at - 1].isspace() or page[at - 1] == '*'


def _squeezed_tail(page: str, size: int) -> tuple:
    """The last characters of *page*, at least *size* of them where it has them, squeezed as
    ``_squeezed`` does; and where each stands in *page*."""
    chars, where = [], []
    i = len(page)
    while i > 0 and len(chars) <= size:
        i -= 1
        if page[i].isspace() or page[i] == '*':
            while i > 0 and (page[i - 1].isspace() or page[i - 1] == '*'):
                i -= 1
            chars.append(' ')
        else:
            chars.append(page[i])
        where.append(i)
    where.reverse()
    return ''.join(reversed(chars)), where


def _prefix_function(want: str) -> list:
    """prefix[k]: the longest proper prefix of want[:k + 1] that is also its suffix."""
    prefix = [0] * len(want)
    k = 0
    for j in range(1, len(want)):
        while k and want[j] != want[k]:
            k = prefix[k - 1]
        if want[j] == want[k]:
            k += 1
        prefix[j] = k
    return prefix


def _line_starts(page: str, at: int) -> bool:
    """Does a line of *page* start at *at* (spaces aside)? Reads back over the spaces before it
    only: a non-space ends every such reading, so all of them read each space once."""
    while at > 0:
        char = page[at - 1]
        if char == '\n':
            return True
        if not (char.isspace() or char == '*'):
            return False
        at -= 1
    return True
