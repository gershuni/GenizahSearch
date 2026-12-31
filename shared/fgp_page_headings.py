# -*- coding: utf-8 -*-
"""The part of a whole manuscript's FGP transcription that is the text of the page on show.

Some of FGP's transcriptions are one text of many pages, each under a heading of its own: ``1r``, ``1v``, ``2r``,
or ``דף 2ב``. Such a text was shown whole on every page of the manuscript: the 52 pages of Yevr. II A 157/1 at once.

``page_part`` finds the sections of the page by their words, against the page's automatic transcription. The
heading's number alone does not place it: a microfilm shows two pages in one image, a scan begins with the binding,
and one text can go with twelve fragments whose own leaf is always ``1r``. Words that most of the sections have count
little. Where no section has the page's words (the page is of a part the text leaves out, or its automatic
transcription is poor) there is no answer, and the text is shown whole, as before.

Nothing is changed in the text: the parts are its own lines, in its order. No Qt, no NiceGUI, no I/O.
"""
from __future__ import annotations

import functools
import math
import re
from collections import Counter
from typing import Callable, Dict, FrozenSet, Iterable, List, Optional, Set, Tuple

# A line that is a page's heading and nothing else. The sides: r / v, recto / verso, א / ב, or ע"א / ע"ב (written
# with any mark, or two apostrophes).
_HEADING = re.compile(r"^\W{0,3}(?:(?:fol?|f|דף|עמ)\W{0,3})?(\d{1,3})[\s,]{0,3}(?:ע\W{1,2})?(r(?:ecto)?|v(?:erso)?|[אב])"
                      r"\W{0,3}$", re.IGNORECASE)
_SIDE = {"א": "r", "ב": "v"}

MIN_WORDS = 6           # of a page or a section, to tell anything by
# Measured on the 2,966 texts with headings (2026-12-31): the share of a page's own section is mostly 0.6-0.9, of
# any other 0.1-0.3. A microfilm's second page may be read worse than its first, so it needs less.
FLOOR = 0.4
FLOOR_OF_ANOTHER = 0.3
SHARE_OF_BEST = 0.5

Section = Tuple[str, str]       # ('2v', its lines, the heading's too)


@functools.lru_cache(maxsize=64)
def sections(content: str) -> Tuple[Section, ...]:
    """The text's pages in its order; () for a text without at least two different headings. What stands before the
    first heading (the shelfmark, a title) is the first page's."""
    lines, starts = (content or "").split("\n"), []
    for n, line in enumerate(lines):
        found = _HEADING.match(line.strip())
        if found:
            side = found.group(2).lower()[0]
            starts.append((n, found.group(1).lstrip("0") + _SIDE.get(side, side)))
    if len({label for _n, label in starts}) < 2:
        return ()
    ends = [n for n, _label in starts[1:]] + [len(lines)]
    return tuple((label, "\n".join(lines[0 if not i else n:end]))
                 for i, ((n, label), end) in enumerate(zip(starts, ends)))


@functools.lru_cache(maxsize=64)
def _weighed(content: str, words_of: Callable[[str], Set[str]]) -> Tuple[Tuple[FrozenSet[str], ...], Dict[str, float]]:
    words = tuple(frozenset(words_of(text)) for _label, text in sections(content))
    count = Counter(word for of in words for word in of)
    return words, {word: math.log((len(words) + 1) / n) for word, n in count.items()}


def places(content: str, page_text: Optional[str], words_of: Callable[[str], Set[str]]) -> List[int]:
    """Which of ``sections(content)`` are on the page whose automatic transcription is *page_text*; [] where that
    cannot be told. *words_of*: a text's words, as both are compared."""
    page = words_of(page_text or "")
    if len(page) < MIN_WORDS or not sections(content):
        return []
    words, weight = _weighed(content, words_of)
    share = {}
    for n, own in enumerate(words):
        whole = sum(weight[w] for w in own)
        if len(own) >= MIN_WORDS and whole:
            # of a page that is shorter than the section, no more than it can hold is asked for
            share[n] = sum(weight[w] for w in own & page) / (whole * min(1.0, len(page) / len(own)))
    best = max(share.values(), default=0.0)
    if best < FLOOR:
        return []
    found = [n for n, s in share.items() if s >= max(FLOOR_OF_ANOTHER, SHARE_OF_BEST * best)]
    # A section of a few words (a blank page, a note) goes with the one before it: it is lost on no page.
    out = []
    for n in found:
        out.append(n)
        while n + 1 < len(words) and len(words[n + 1]) < MIN_WORDS:
            n += 1
            out.append(n)
    if found and found[0] and all(len(w) < MIN_WORDS for w in words[:found[0]]):
        out = list(range(found[0])) + out
    return sorted(set(out))


def joined(content: str, numbers: Iterable[int]) -> Tuple[str, str]:
    """The sections *numbers* of the text as one text, and their headings: ``('...', '4v, 5r')``."""
    of = sections(content)
    chosen = [of[n] for n in numbers]
    return "\n".join(text for _label, text in chosen).strip("\n"), ", ".join(label for label, _text in chosen)


def labelled(content: str, labels: Iterable[str]) -> List[int]:
    """The sections with these headings: a translation's, which has no words of the page's, by its edition's."""
    wanted = set(labels)
    return [n for n, (label, _text) in enumerate(sections(content)) if label in wanted]


def of_other_pages(content: str, manuscript_text: Optional[str], words_of: Callable[[str], Set[str]]) -> bool:
    """Do the manuscript's automatic transcriptions have nearly all of the text's pages? Then a page with no
    writing (a binding, a microfilm's first image) is not one of them, and the text is not opened on it."""
    whole = words_of(manuscript_text or "")
    told = [w for w in _weighed(content, words_of)[0] if len(w) >= MIN_WORDS]
    return bool(told) and sum(len(w & whole) >= len(w) / 2 for w in told) >= 0.8 * len(told)
