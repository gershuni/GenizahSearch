# -*- coding: utf-8 -*-
"""Where a Catalog search's words stand in what is known about a manuscript.

The search reads a file of its own (``shared/catalog_text_service.py``), whose records are the catalogues'
texts one by one; ``shared/manuscript_info.py`` gives the same texts by catalogue and by field. ``place`` finds
each matching record there, by its words, and says which are nowhere in it: a note of a kind that no catalogue
page lists, or a translation into the other language. Those are shown apart.

Texts are compared by the words the search itself knows them by (``shared/catalog_text_normalize.py``), so
neither vowel signs nor punctuation tell them apart. No user interface.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

from shared.catalog_text_normalize import tokens
from shared.manuscript_info import Info, Record

#: A record of the search may stand in several fields (a title and its author), or in part (a name without how
#: the manuscript spells it): the part of its words that is enough.
ENOUGH = 0.4
_BETWEEN = "\x1f"


@dataclass
class Placed:
    """*marks*: a text, or its translation, as it is written -> the places of the words that were found in it.
    *sources*: the names of the catalogues that have one. *turned*: the texts found only in their translation,
    *kept*: those that have a translation, or may be given one, and were found only as written. *rest*: the
    matches that are nowhere in the info."""
    marks: dict = field(default_factory=dict)
    sources: set = field(default_factory=set)
    turned: list = field(default_factory=list)
    kept: list = field(default_factory=list)
    rest: list = field(default_factory=list)


class _Words:
    """A text's words: their keys in one line, to look for a run of them, and whose each key is."""

    def __init__(self, text: str) -> None:
        self.text, self.tokens = text, tokens(text)
        self.of = [at for at, token in enumerate(self.tokens) for _key in token.keys]
        self.line = _BETWEEN + "".join(key + _BETWEEN for token in self.tokens for key in token.keys)

    def runs(self, other: "_Words") -> Iterable[int]:
        """Every place, in keys, where the whole of *other* stands in this."""
        at = self.line.find(other.line) if other.of else -1
        while at >= 0:
            yield self.line.count(_BETWEEN, 0, at)
            at = self.line.find(other.line, at + 1)


class _Match:
    def __init__(self, match: Any) -> None:
        self.words = _Words(match.text)
        spans = set(map(tuple, match.spans))
        self.found = {at for at, of in enumerate(self.words.of)
                      if (self.words.tokens[of].start, self.words.tokens[of].end) in spans}
        self._keys = self.words.line.split(_BETWEEN)[1:-1]

    def _named(self, places: Iterable[int]) -> set:
        return {self._keys[at] for at in places}

    def within(self, texts: Iterable[_Words]) -> dict:
        """{text: the words of it that were found}, where *texts*, of one record, say what this match says: each
        word that was found, once at least."""
        said, seen, out = set(), set(), {}
        for one in texts:
            for at in one.runs(self.words):                  # the whole of it, and perhaps more
                said.update(range(len(self.words.of)))
                seen |= self.found
                out.setdefault(one.text, set()).update(one.of[at + key] for key in self.found)
            for at in self.words.runs(one):                  # a part of it
                part = range(at, at + len(one.of))
                said.update(part)
                here = self.found.intersection(part)
                seen |= here
                if here:
                    out.setdefault(one.text, set()).update(one.of[key - at] for key in here)
        enough = seen and self._named(seen) == self._named(self.found) and len(said) >= ENOUGH * len(self.words.of)
        return out if enough else {}


def place(info: Info, matches: Iterable[Any]) -> Placed:
    """Where the search's *matches* (``CatalogTextService.matches``) stand in *info*."""
    placed, known = Placed(), {}

    def words(text: str) -> _Words:
        if text not in known:
            known[text] = _Words(text)
        return known[text]

    records: list[tuple[Optional[str], Record]] = [(None, Record(None, list(info.facts)))]
    records += [(source.name, record) for source in info.sources for record in source.records]
    pairs = [(name, [text for text in ([record.line] if record.line else []) + [
        text for one in record.fields for text in one.texts] if not text.word]) for name, record in records]
    found: dict = {}
    for match in matches:
        looked, there = _Match(match), False
        for name, texts in pairs:
            marks = looked.within([words(said) for text in texts for said in (text.text, text.stored) if said])
            if marks:
                there = True
                if name is not None:
                    placed.sources.add(name)
                for said, at in marks.items():
                    found.setdefault(said, set()).update(at)
        if not there:
            placed.rest.append(match)
    placed.marks = {said: tuple((known[said].tokens[at].start, known[said].tokens[at].end) for at in sorted(places))
                    for said, places in found.items()}
    for _name, texts in pairs:
        for text in texts:
            written, translated = text.text in placed.marks, text.stored in placed.marks
            if translated and not written:
                placed.turned.append(text)
            elif written and not translated and (text.stored or text.ask):
                placed.kept.append(text)
    return placed
