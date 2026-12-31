# -*- coding: utf-8 -*-
"""Which of a record's call numbers both apps show as its shelfmark (2026-12-30).

``libraries.csv`` gives a record several call numbers and does not say whose each is. The apps showed
the shortest, and the shortest is often a former owner's: JTS Ms. 9690 was "Ms. 222", its number in the
Sassoon collection, and British Library Or. 10578A.2 was "Ms. 1342.2", its number in Gaster's.

The file does say whose a number is where it writes the library or collector out before it: ``The British Library
Or. 10578A.2`` beside ``Gaster, Moses Collection Ms. 1342.2``. ``shown_shelfmark`` reads that:

* **The shortest call number is shown, as before,** unless the file writes that same number out under
  another owner's name, or it is no shelfmark at all (no digit in it, or an image file's name).
* **Then the record's number at the library that holds it is shown:** the shortest call number that is
  the same as one written out under the holding library's own name. A record with no such number keeps
  the shortest: nothing says what its number is.
* **Of two numbers that one library gave the manuscript, the one in use is shown** where it is known
  (``shared/current_shelfmarks.py``): ``Ms. VII 173.3``, not Mosseri's old ``Ms. L 241``.
* **Among several numbers of the library's own**, one that another continues gives way to it
  (``Or. 10126`` to ``Or. 10126(3)``); then the one that ends with the number shown until now (its
  series added: ``Ms. ENA 153.6`` for ``Ms. 153.6``), then the one that ends with the same leaf, then the
  shortest. Where the shortest was no shelfmark, only a single number replaces it: the file does not say
  which of two comes first (the rule of ``shared/heading_shelfmark.py``).

Only the library's name written out counts. Choosing among a record's plain call numbers without it gave
numbers the catalogue contradicts (a British Library ``Or. 10578S`` beside its own ``Or. 10578G``).

The number shown until now stays findable: ``MetadataManager`` keeps it as ``former_shelfmark`` on the
record, ``shown_names`` and ``shelfmark_map`` give both, and the shelfmark lookup reads every call number
in any case. What was written before the change (the computed identifications, the shelf tree, a reader's
lists and joins) keeps the shelfmark it was written with: ``shown_now`` gives the current one, once the
catalogue is loaded, and is asked where such a name is read, so that names are compared as they are shown.

No Qt, no NiceGUI, no I/O.
"""
from __future__ import annotations

import functools
import re
from collections import Counter
from typing import Callable, Iterable, Iterator, Mapping, Optional, Sequence

from shared.browse_map_utils import LIBRARY_CODES
from shared.catalog_shelfmark import head_codes

_DIGIT = re.compile(r"\d")
_LAST_NUMBER = re.compile(r"(\d+[a-z]?)\W*$")
_FILE_NAME = re.compile(r"\.(?:tiff?|jpe?g|png|pdf)$|_", re.IGNORECASE)
_LEADING_MS = re.compile(r"^mss?\.?\s+", re.IGNORECASE)
# What a name before a call number has and a series does not: a comma (``Sassoon, David Solomon``) or one of
# these words. ``T-S``, ``Ms. Gaster`` and ``Ms. ENA`` are series.
_OWNER = re.compile(r",|\b(?:library|libraries|collection|community|seminary|university|institute|academy|"
                    r"college|foundation|museum|gallery|society)\b", re.IGNORECASE)
_TRAILING_MS = re.compile(r"[\s,]+mss?\.?$", re.IGNORECASE)

# Names the file writes a library by that are not its name in LIBRARY_CODES.
_ALSO_NAMED = {
    "AIU": ("library of the alliance israélite universelle",),
    "Geneva": ("library of geneva.",),
    "HAS": ("library of the hungarian academy of sciences",),
    "Heidelberg": ("university library heidelberg",),
    "Katz": ("library at the herbert d. katz center for advanced judaic studies, university of pennsylvania",),
    "Senckenberg": ("university library johann christian senckenberg",),
}


def _spaced(text: str) -> str:
    return " ".join((text or "").split())


def key(number: str) -> str:
    """What two writings of one call number share: no leading ``Ms.``, no spaces, no case."""
    return _LEADING_MS.sub("", _spaced(number).casefold()).replace(" ", "")


def shortest(numbers: Sequence[str]) -> str:
    """The shortest call number, the first on a tie: what the apps showed for every record."""
    out = numbers[0] if numbers else ""
    for n in numbers:
        if n and len(n) < len(out):
            out = n
    return out


@functools.lru_cache(maxsize=None)
def _names(library_code: str) -> tuple:
    """The names the file writes the library by before a number, casefolded, longest first."""
    names = {n.casefold() for n in _ALSO_NAMED.get(library_code, ())}
    full = _spaced(str(LIBRARY_CODES.get(library_code) or "")).casefold()
    if full and library_code != "LOCAL":
        names |= {full, full[4:] if full.startswith("the ") else "the " + full}
    return tuple(sorted(names, key=len, reverse=True))


@functools.lru_cache(maxsize=8192)
def _whose(head: str, library_code: str) -> Optional[bool]:
    """Whose name stands before a number: True the library's (by its name, or a collector's whose
    collection is the library: ``Sofer, David`` for Sofer), False another owner's, None no owner's name
    (``Ms.``, ``T-S``). Cached: the file has a few hundred of them."""
    if not head[-1:].isspace():
        return None
    name = _TRAILING_MS.sub("", _spaced(head)).strip(" ,")
    if not _OWNER.search(name):
        return None
    name = name.casefold()
    return name in _names(library_code) or library_code in head_codes(name)


_HEAD = re.compile(r"^(.+?)[,\s]+(?=mss?\.?\s)", re.IGNORECASE)


def own_numbers(library_code: str, numbers: Iterable[str]) -> dict:
    """``{key: the long form}`` of the numbers written out under the library's own name."""
    names = _names(library_code)
    out: dict = {}
    for number in numbers:
        text = _spaced(number)
        folded = text.casefold()
        rest = next((text[len(n):] for n in names if folded.startswith(n + " ")), None)
        if rest is None:
            m = _HEAD.match(text)
            if m and _whose(m.group(1) + " ", library_code):
                rest = text[m.end():]
        rest = (rest or "").strip(" ,")
        if rest and _DIGIT.search(rest):
            out.setdefault(key(rest), number)
    return out


def _continues(longer: str, k: str) -> bool:
    return longer != k and longer.startswith(k) and not longer[len(k)].isalnum()


def _last_number(number: str) -> str:
    m = _LAST_NUMBER.search(number.casefold())
    return m.group(1) if m else ""


def shown_shelfmark(library_code: Optional[str], call_numbers: Optional[Sequence[str]], current: str = "") -> str:
    """The call number to show for a record of ``library_code`` with ``call_numbers`` (stripped, in the
    file's order). *current*: ``current_shelfmark(sys_id)``, shown where the record still has it. See the
    module's docstring."""
    numbers = [n for n in (call_numbers or ()) if n]
    if current and current in numbers:
        return current
    shown = shortest(numbers)
    code = library_code or ""
    if len(numbers) < 2 or not code:
        return shown
    no_shelfmark = not _DIGIT.search(shown) or bool(_FILE_NAME.search(shown))
    if not no_shelfmark:
        another = False
        for n in numbers:
            if n.endswith(shown) and len(n) > len(shown):
                whose = _whose(n[:-len(shown)], code)
                if whose:
                    return shown
                another = another or whose is False
        if not another:
            return shown
    own = own_numbers(code, numbers)
    if not own or key(shown) in own:
        return shown
    if no_shelfmark and len(own) > 1:
        return shown
    kept = {k: long for k, long in own.items() if not any(_continues(other, k) for other in own)}
    was, leaf = key(shown), _last_number(shown)
    choices = [n for n in numbers if key(n) in kept and not _FILE_NAME.search(n)] or list(kept.values())
    return min(choices, key=lambda n: (not key(n).endswith(was), not leaf or _last_number(n) != leaf, len(n)))


def shown_names(row: Optional[Mapping]) -> Iterator[str]:
    """The shelfmark a catalogue row is shown by, then the one it was shown by before, if another: for a
    search or a map that went by the shown shelfmark alone, so the former one still finds the record."""
    if not isinstance(row, Mapping):
        return
    for field in ("shelfmark", "former_shelfmark"):
        value = row.get(field)
        if value and isinstance(value, str):
            yield value


def shelfmark_map(bank: Mapping[str, Mapping], normalize: Callable[[str], str],
                  more: Iterable[tuple] = ()) -> dict:
    """``{normalized shelfmark: sys_id}`` of a catalogue, the first record of each, then of *more*, ``(sys_id,
    shelfmark)`` pairs. Without those the change made two records' (``contested``)."""
    bank = dict(bank)       # as it is now: the desktop may still be reading it in, on another thread
    names = [(normalize(row.get("shelfmark") or ""), sys_id, "former_shelfmark" in row) for sys_id, row in bank.items()]
    names += [(normalize(row["former_shelfmark"]), sys_id, True) for sys_id, row in bank.items() if "former_shelfmark" in row]
    left_out = contested(names)
    out: dict = {}
    for norm, sys_id, _changed in names:
        if norm and norm not in left_out:
            out.setdefault(norm, sys_id)
    for sys_id, name in more:
        norm = normalize(name or "")
        if norm and norm not in left_out:
            out.setdefault(norm, sys_id)
    return out


def contested(names: Iterable[tuple]) -> set:
    """The shelfmarks of two records or more, one of which has it, or had it, by the change: ``Ms. 1860``, one's
    now and another's before; ``Or. 10804.1`` beside ``Or.1080 4.1``, which are written alike without their signs.
    Which is meant is not known, and the lookup that finds them all is asked. (Two records that have always shared
    one are still told apart by nothing: the first.) *names*: ``(normalized shelfmark, sys_id, changed)``."""
    first, several, changed = {}, set(), set()
    for norm, sys_id, by_the_change in names:
        if first.setdefault(norm, sys_id) != sys_id:
            several.add(norm)
        if by_the_change:
            changed.add(norm)
    return several & changed


# {sys_id: (the shelfmark it was shown by before, the one it is shown by)}, of the catalogue loaded last,
# and {key: the one shown now} of the former ones that are no other record's.
_renamed: dict = {}
_one_records: dict = {}
# The page that "Add page to list" writes after a shelfmark (web/pages/browse.py), in either language
_ITEM_PAGE = re.compile(r"\s-\s(?:Page|עמוד|דף)\s+\S+$")


def set_renamed(renamed: Mapping[str, tuple], shown: Iterable[str] = ()) -> None:
    """The records whose shown shelfmark changed, from the catalogue just read (``MetadataManager``);
    *shown*: what every record of it is shown by."""
    global _renamed, _one_records
    former = Counter(key(was) for was, _now in renamed.values())
    names = {"".join(name.split()).casefold() for name in shown}

    def is_shown(k: str) -> bool:       # a name of that ``key``; making every name's own takes three times as long
        return not names.isdisjoint((k, *(ms + k for ms in ("ms.", "ms", "mss.", "mss"))))
    _one_records = {k: now for was, now in renamed.values() if former[k := key(was)] == 1 and not is_shown(k)}
    _renamed = dict(renamed)


def joins_as_shown(rows: Iterable[dict]) -> list:
    """Rows of the readers' joins (the ``fragment_joins`` table) with both fragments' shelfmarks as they are
    shown now, so that a fragment saved under its former one is the same fragment."""
    ends = (("fragment_a_shelfmark", "fragment_a_sys_id"), ("fragment_b_shelfmark", "fragment_b_sys_id"))
    return [{**row, **{name: shown_now(row.get(sys_id), row[name]) for name, sys_id in ends if row.get(name)}} for row in rows]


def items_as_shown(rows: Optional[Iterable[dict]]) -> list:
    """Rows of a reader's list, or of the manuscripts last seen, with the shelfmarks shown now."""
    return [{**row, "shelfmark": shown_now(row.get("sys_id"), row["shelfmark"])} if row.get("shelfmark") else row
            for row in rows or ()]


def former_of(sys_id) -> str:
    """The shelfmark the record was shown by before the change; '' where it did not change."""
    return _renamed.get(str(sys_id or ""), ("",))[0]


def shown_now(sys_id, name: Optional[str]) -> Optional[str]:
    """``name``, or the shelfmark the record is shown by now where ``name`` is the one before it (a page
    written after it stays): for what was written before the change. Without a *sys_id*, only where the
    former shelfmark was that one record's. Before the catalogue is loaded, ``name``."""
    if not name or not _renamed:
        return name
    page = _ITEM_PAGE.search(name)
    bare, page = (name[:page.start()], page.group(0)) if page else (name, "")
    if not sys_id:
        now = _one_records.get(key(bare))
        return now + page if now else name
    was = _renamed.get(str(sys_id))
    return was[1] + page if was and bare == was[0] else name
