"""Shelfmark aliases: the exact spellings worth trying for a loosely written shelfmark.

The manuscript the catalogue stores as `L-G Bib.VI.26` is also written `L-G Bible 6.26` (the
holding library's own way of writing it), `Lewis-Gibson Bible 6.26` and
`MS-LG-BIBLE-00006-00026`, and the resolver found nothing for any of them. `alias_candidates(query)` rewrites such a spelling
into the catalogue's: `L-G Bib. VI 26`. Likewise the Bodleian leaf the catalogue stores as
`MS heb. e.25/5`, which the literature cites `Bodl. MS Heb. e. 25, fol. 5`: it becomes
`MS heb. e.25/5`.

What an alias may do, and what it may not:

* **An alias changes how a shelfmark is written, never which manuscript is meant.** Each rule
  only renames parts of a shelfmark (the collection, the series word, the volume's numeral) into
  the words the catalogue uses for the same thing. A spelling that already names a manuscript
  is never rewritten into another: a stored spelling gives no candidates at all, so
  `L-G Bib. V 26` keeps its own answer.
* **This module only proposes spellings.** It does not know whether a candidate exists. The
  caller looks each candidate up with the resolver, exactly, and takes only an exact answer;
  a candidate the catalogue does not hold is dropped there. Nothing here reads the catalogue.
* **Only a complete shelfmark is rewritten:** collection, series, volume and number. A partial
  one (`L-G Bib`), one that fits no rule (`T-S Ar.6.26`, `L-G Bib.626`), or a volume the series
  does not have (`L-G Bible 9.1`) gives no candidates. A Bodleian shelfmark is its series
  letter and volume, with or without a leaf; a leaf is read only as digits, so `fol. 5a` (a
  side, or a lettered leaf of its own) and `fols. 5-6` give none.
* **Pure:** standard library only, no I/O, no state. `normalize_shelfmark` and every stored key
  are unchanged.

The rules are a table, `ALIAS_RULES`, one rule per collection: a `CollectionRule` for one whose
series have Roman volumes (Lewis-Gibson), a `LeafRule` for one cited by series letter, volume
and leaf (the Bodleian). Each has its own tests in `tests/test_shelfmark_alias.py`, including
one that checks it against `libraries.csv`. A new rule is added only for a class of spellings a
log shows.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

__all__ = [
    "ALIAS_RULES", "BODLEIAN", "CollectionRule", "LEWIS_GIBSON", "LeafRule", "SeriesRule", "alias_candidates",
]


@dataclass(frozen=True)
class SeriesRule:
    """One series of a collection whose stored volumes are Roman numerals.

    `stored` is the series as the catalogue writes it (`Bib.`); `words` are the spellings read as
    this series, lower case and without a dot (the stored one among them); `volumes` are the
    Roman volumes the catalogue has for it, and no others are proposed.
    """

    stored: str
    words: frozenset[str]
    volumes: tuple[str, ...]


@dataclass(frozen=True)
class CollectionRule:
    """One collection: how it may be written, and its series.

    `stored` is the collection as the catalogue writes it (`L-G`); `names` is a regular
    expression for the ways it may be written (the stored one among them); `classmark` is the
    collection's code in Cambridge's classmark ids (`MS-LG-BIBLE-00006-00026`), or None.
    """

    name: str
    stored: str
    names: str
    classmark: str | None
    series: tuple[SeriesRule, ...]

    def series_for(self, word: str) -> SeriesRule | None:
        word = word.casefold()
        for series in self.series:
            if word in series.words:
                return series
        return None


LEWIS_GIBSON = CollectionRule(
    name="Lewis-Gibson",
    stored="L-G",
    names=r"l-?g|lewis[\s-]*gibson",
    classmark="lg",
    series=(
        SeriesRule("Ar.", frozenset({"ar", "arabic"}), ("I", "II")),
        SeriesRule("Bib.", frozenset({"bib", "bible"}), ("I", "II", "III", "IV", "V", "VI", "VII")),
        SeriesRule("Lit.", frozenset({"lit", "liturgy", "liturgica"}), ("I", "II", "III")),
        SeriesRule("Talm.", frozenset({"talm", "talmud"}), ("I", "II")),
    ),
)



@dataclass(frozen=True)
class LeafRule:
    """One collection whose shelfmark is a fonds, a series letter, a volume and a leaf, cited in
    the literature with the library in front and the leaf as a folio: the catalogue's
    `MS heb. e.25/5` is `Bodl. MS Heb. e. 25, fol. 5`.

    `stored` is the shelfmark's head as the catalogue writes it (`MS heb.`); `libraries` a regular
    expression for the library's names that may stand in front, dropped; `fonds` one for the
    fonds word as written; `letters` the series letters the catalogue has (lower case);
    `folio` one for the words read as a leaf (`fol.`, `fols.`, `f.`).
    """

    name: str
    stored: str
    libraries: str
    fonds: str
    letters: str
    folio: str


BODLEIAN = LeafRule(
    name="Bodleian",
    stored="MS heb.",
    libraries=r"oxford|bodleian(?:\s+librar(?:y|ies))?|bodl",
    fonds="heb",
    letters="abcdefg",
    folio=r"fols?|f",
)

ALIAS_RULES: tuple[CollectionRule | LeafRule, ...] = (LEWIS_GIBSON, BODLEIAN)

# Parts are separated by spaces, dots, commas or slashes; at least one between any two parts.
_SEP = r"[\s.,/]+"
# A volume or number field: at most nine digits. No shelfmark comes near it (the catalogue's
# longest is three; Cambridge pads to five), and int() raises past 4,300 digits.
_DIGITS = r"[0-9]{1,9}"
_FLAGS = re.IGNORECASE | re.ASCII

_ROMAN_VALUES = (
    (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I"),
)


def _roman(number: int) -> str | None:
    """1..39 as a Roman numeral (enough for any volume in the table), else None."""
    if not 1 <= number <= 39:
        return None
    out = []
    for value, letters in _ROMAN_VALUES:
        count, number = divmod(number, value)
        out.append(letters * count)
    return "".join(out)


def _loose_pattern(rule: CollectionRule) -> re.Pattern[str]:
    # collection, series word, volume (Arabic or Roman), number: complete, nothing after it.
    return re.compile(
        rf"^\s*(?P<collection>{rule.names}){_SEP}(?P<series>[a-z]+){_SEP}"
        rf"(?P<volume>{_DIGITS}|[ivx]+){_SEP}(?P<number>{_DIGITS})\s*$",
        _FLAGS,
    )


def _classmark_pattern(rule: CollectionRule) -> re.Pattern[str] | None:
    if rule.classmark is None:
        return None
    # MS-LG-BIBLE-00006-00026: the volume and the number zero-padded.
    return re.compile(
        rf"^\s*ms-{rule.classmark}-(?P<series>[a-z]+)-(?P<volume>{_DIGITS})-(?P<number>{_DIGITS})\s*$",
        _FLAGS,
    )


def _leaf_pattern(rule: LeafRule) -> re.Pattern[str]:
    # [library ...] [MS] fonds letter volume [leaf]: complete, nothing after it. The leaf follows
    # a slash, dot, comma or space (the catalogue's way) or a folio word (the literature's); the
    # letter comes before the volume, so the series letter `f` is never read as `f.` a leaf.
    return re.compile(
        rf"^\s*(?P<library>(?:(?:{rule.libraries})[\s.,]+)+)?(?:ms[\s.]*)?(?:{rule.fonds})[\s.]+"
        rf"(?P<letter>[{rule.letters}])[\s.]+(?P<volume>{_DIGITS}\*?)"
        rf"(?:(?:(?P<folio>[\s,]+(?:{rule.folio})[\s.]*)|[\s.,/]+)(?P<leaf>{_DIGITS}))?\s*$",
        _FLAGS,
    )


def _written(rule: CollectionRule, series: SeriesRule, volume: str, number: str) -> str:
    return f"{rule.stored} {series.stored} {volume} {number}"


def _from_loose(rule: CollectionRule, match: re.Match[str]) -> str | None:
    series = rule.series_for(match["series"])
    if series is None:
        return None
    volume_text = match["volume"]
    if volume_text.isdigit():
        volume = _roman(int(volume_text))
        renamed_volume = True
    else:
        volume = volume_text.upper()
        renamed_volume = False
    if volume not in series.volumes:
        return None
    renamed_collection = re.sub(r"\W+", "", match["collection"]).casefold() != (
        re.sub(r"\W+", "", rule.stored).casefold()
    )
    renamed_series = match["series"].casefold() != series.stored.rstrip(".").casefold()
    if not (renamed_collection or renamed_series or renamed_volume):
        # Already the catalogue's spelling: the exact match answers it, not an alias.
        return None
    return _written(rule, series, volume, match["number"])


def _from_classmark(rule: CollectionRule, match: re.Match[str]) -> str | None:
    series = rule.series_for(match["series"])
    if series is None:
        return None
    volume = _roman(int(match["volume"]))
    number = int(match["number"])
    if volume not in series.volumes or number < 1:
        return None
    return _written(rule, series, volume, str(number))


def _from_leaf(rule: LeafRule, match: re.Match[str]) -> str | None:
    if not (match["library"] or match["folio"]):
        # Already the catalogue's spelling, give or take its dots: the resolver reads it as is.
        return None
    written = f"{rule.stored} {match['letter'].lower()}.{match['volume']}"
    return f"{written}/{match['leaf']}" if match["leaf"] else written


def _collection_reader(rule: CollectionRule):
    loose, classmark = _loose_pattern(rule), _classmark_pattern(rule)

    def read(query: str) -> str | None:
        match = loose.match(query)
        if match:
            return _from_loose(rule, match)
        if classmark is not None:
            match = classmark.match(query)
            if match:
                return _from_classmark(rule, match)
        return None
    return read


def _leaf_reader(rule: LeafRule):
    pattern = _leaf_pattern(rule)

    def read(query: str) -> str | None:
        match = pattern.match(query)
        return _from_leaf(rule, match) if match else None
    return read


_READERS = tuple(
    _collection_reader(rule) if isinstance(rule, CollectionRule) else _leaf_reader(rule) for rule in ALIAS_RULES
)


def alias_candidates(query: str | None) -> tuple[str, ...]:
    """The catalogue spellings worth trying for `query`, in the order of the rule table.

    Empty when no rule rewrites it: a partial shelfmark, another collection, a volume the series
    does not have, or a spelling that is already the catalogue's. The caller checks each
    candidate against the resolver, exactly; a candidate is a spelling, not a match.
    """
    if not query or not isinstance(query, str):
        return ()
    out: list[str] = []
    for read in _READERS:
        candidate = read(query)
        if candidate and candidate not in out:
            out.append(candidate)
    return tuple(out)
