# -*- coding: utf-8 -*-
"""Which words of a Joins Lab result were the ones looked for: the lines a result shows with them marked, and
where they stand in the text of its page, for Compare. The website's are web/components/candidate_cards.py
and web/hit_marks.py.

*hits* is ``joins_sentence.hit_lines`` of the search that ran: a match over two line ends holds the whole
second line, though only its last words were asked for. *torn* is a row's own account of the words it has at
the tear (``shared/torn_lines.py``). Pure. Tests: tests/test_desktop_joins_forms.py.
"""
from __future__ import annotations

import re
from html import escape
from itertools import groupby
from typing import Any, Iterable, Optional

from shared.new_readings import with_pointed
from shared.search_regex import SearchBudgetExceeded, compile as compile_search_regex, search_budget
from shared.snippet_hit import snippet_hit_span
from shared.torn_lines import shown_lines

Span = tuple[int, int]
#: A hit in a result's snippet.
_HIT_RE = re.compile(r"\*([^*]+)\*")


def _merged(spans: Iterable[Span]) -> list[Span]:
    out: list[Span] = []
    for a, b in sorted(s for s in spans if s[1] > s[0]):
        if out and a <= out[-1][1]:
            out[-1] = (out[-1][0], max(b, out[-1][1]))
        else:
            out.append((a, b))
    return out


def _pattern_spans(text: str, pattern: Optional[str]) -> list[Span]:
    if not pattern:
        return []
    flags = re.IGNORECASE
    if "\\n" in pattern or pattern.startswith("^"):
        flags |= re.MULTILINE
    spans: list[Span] = []

    def keep(match: Any) -> str:
        spans.append(match.span())
        return match.group()
    try:
        with search_budget(seconds=0.25):
            compile_search_regex(pattern, flags).sub(keep, text)
    except (re.error, SearchBudgetExceeded):
        return []
    # Whole words where there are any: a word found also stands inside longer ones.
    whole = [(a, b) for a, b in spans if not text[a - 1:a].isalnum() and not text[b:b + 1].isalnum()]
    return whole or spans


def _asked_for(text: str, start: int, end: int, hits: Any) -> list[Span]:
    """What to mark in the match ``text[start:end]``: the words asked for alone, when it runs over lines and
    *hits* tells how many of them each line has and where; else all of it, line by line."""
    lines, at = [], start
    for part in text[start:end].split("\n"):
        lines.append((at, at + len(part)))
        at += len(part) + 1
    if len(lines) < 2 or not hits or hits[-1][0] != len(lines) - 1:
        return lines
    out = []
    for line, count, place in hits:
        a, b = lines[line]
        words = [m.span() for m in re.finditer(r"\S+", text[a:b])]
        words = words[:count] if line == 0 or (place == "start" and line != hits[-1][0]) else words[-count:]
        if words:
            out.append((a + words[0][0], a + words[-1][1]))
    return out or lines


def _fit_spans(text: str, lines: Any) -> list[Span]:
    """Where in *text* the words found at the tear stand: *lines* are those the row shows, found again one
    after the other, a long one by the part shown."""
    page, at = [], 0
    for line in text.split("\n"):
        if line.strip():
            page.append((at, line))
        at += len(line) + 1

    def _at(line: str, shown: str) -> int:
        if shown == line:
            return 0
        head, tail = shown.startswith("\u2026"), shown.endswith("\u2026")
        part = shown[head:len(shown) - tail]
        k = line.find(part) if part and (head or tail) else -1
        return k if k >= 0 and (head or k == 0) and (tail or k + len(part) == len(line)) else -1

    out, first = [], 0
    for run in [list(run) for skip, run in groupby(lines or [], key=lambda line: line is None) if not skip]:
        for n in range(first, len(page) - len(run) + 1):
            found = [_at(page[n + i][1], shown) for i, (shown, _spans) in enumerate(run)]
            if min(found) < 0:
                continue
            for i, (shown, spans) in enumerate(run):
                begin = page[n + i][0] + found[i] - (shown != page[n + i][1] and shown.startswith("\u2026"))
                out += [(begin + a, begin + b) for a, b in spans]
            first = n + len(run)
            break
    return out


def found_spans(text: str, cand: Any, hits: Any = (), torn: Optional[dict] = None) -> list[Span]:
    """Where the words searched for stand in *text*, a page of *cand* whole, as its result marks them."""
    if not text:
        return []
    if torn:
        return _merged(_fit_spans(text, torn.get("lines")))
    matches = _pattern_spans(text, getattr(cand, "highlight_pattern", None))
    own = snippet_hit_span(text, getattr(cand, "snippet", None))
    if own and not any(a < own[1] and own[0] < b for a, b in matches):
        matches.append(own)
    if not matches:         # MiDRASH-Dicta's own marks (points, a doubtful letter) stand inside its words
        matches = with_pointed(text, (), _HIT_RE.findall(getattr(cand, "snippet", None) or ""))
    return _merged(span for a, b in matches for span in _asked_for(text, a, b, hits))


def result_lines(cand: Any, hits: Any = (), torn: Optional[dict] = None) -> list:
    """What a result shows: ``[text, [[from, to], ...]]`` for each of its lines with the words found and one or
    two beside them, None where lines were left out. A look-alike, which was not found by words, has its first."""
    if torn:
        return list(torn.get("lines") or [])
    text = getattr(cand, "full_text", None) or getattr(cand, "snippet", None) or ""
    spans = found_spans(text, cand, hits)
    if not spans:
        return [[line.strip(), []] for line in text.split("\n") if line.strip()][:4]
    marks, row, at = [], 0, 0
    for line in text.split("\n"):
        if line.strip():
            for a, b in spans:
                if a < at + len(line) and b > at:
                    marks.append((row, max(a, at), min(b, at + len(line))))
            row += 1
        at += len(line) + 1
    return shown_lines(text, tuple(marks)) if marks else []


def lines_html(lines: Iterable, tones: Any) -> str:
    """*lines* (``result_lines``) as rich text, from the right, the words found on the hits' ground."""
    out, left_out = [], False
    for line in lines:
        if line is None:
            left_out = True
            continue
        text, spans = line
        made, at = (f"<span style='color:{tones.muted_text}'>\u2026 </span>" if left_out else ""), 0
        left_out = False
        for a, b in spans:
            made += (escape(text[at:a]) + f"<span style='background-color:{tones.hit_bg};color:{tones.hit_text}'>"
                     + escape(text[a:b]) + "</span>")
            at = b
        out.append(made + escape(text[at:]))
    return "<div dir='rtl' align='right'>" + "<br>".join(out) + "</div>" if out else ""


def page_html(text: str, spans: Iterable[Span], tones: Any, rtl: bool = True) -> str:
    """The text of a page whole, its found words marked: every line stays a line of the pane. *rtl* False: an
    English translation."""
    made, at = "", 0
    for a, b in spans:
        # A mark ends with its line and opens again on the next.
        inside = f"</span><br><span style='background-color:{tones.hit_bg};color:{tones.hit_text}'>".join(
            escape(part) for part in text[a:b].split("\n"))
        made += (escape(text[at:a]).replace("\n", "<br>")
                 + f"<span style='background-color:{tones.hit_bg};color:{tones.hit_text}'>{inside}</span>")
        at = b
    return f"<div dir='{'rtl' if rtl else 'ltr'}'>{made + escape(text[at:]).replace(chr(10), '<br>')}</div>"


__all__ = ["found_spans", "lines_html", "page_html", "result_lines"]
