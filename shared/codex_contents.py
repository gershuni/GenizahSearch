# -*- coding: utf-8 -*-
"""The works of a codex, as Ktiv lists them: its table of contents, and each work's own page there.

NLI catalogues a codex of several works in one record, whose title often says no more than "a collection", and
lists the works in its MARC field 505, a field to a work: ``2) דף 29א-34ב: מדרש תנחומא (קטעים).``. The record is
the one the apps fetch anyway (``MetadataManager.fetch_marc_data``, key ``contents``: the lines as they are
written); ``parse`` reads a line.

Each work has a record of its own too, which our catalogue does not hold. The library's public catalogue gives
them all, whole, in one request (``fetch_works``): a work is a record whose field 773 names the codex. ``matched``
joins them to the lines, by the leaves first and by the title second, and leaves a line alone where it is not sure.
A codex may have works and no table: then they are the table (``listed``).

The list stands without the works' records. A record that is kept on disk from before its contents were read is
still used as it is. NLI writes a note of its own on a record that has a table or works (``_SAYS_SO``), so the kept
record tells whether there are any: only then, and only for a reader who opens the manuscript's Info, is it asked for
again. ``kept`` gives what the disk has and
says whether that is all; where it is not, ``ask`` fetches the rest, off the thread that draws and after the pane is
drawn, and says nothing when the library does not answer. A manuscript the catalogue has twice (``shared/same_manuscript.py``) has one table of contents,
under whichever of its records it is opened.

No user interface. Only ``ask`` and ``fetch_works`` use the network.
"""
from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass
from functools import partial
from typing import Any, Iterable, Mapping, NamedTuple, Optional
from urllib.parse import urlencode

from shared import nli_metadata_store as store
from shared import same_manuscript
from shared.config import Config
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from shared.upstream_fetch import guarded_get

logger = logging.getLogger(__name__)

#: The library's public catalogue. Its own host, so its own circuit breaker: a catalogue that is down never
#: stops the images, and the other way round.
CATALOGUE_HOST = "nli.alma.exlibrisgroup.com"
CATALOGUE_URL = f"https://{CATALOGUE_HOST}/view/sru/972NNL_INST"
#: The most records one request gives; the works past it stay without a link.
MOST_WORKS = 50
#: (connect, read) in seconds. Nothing waits for it.
TIMEOUT = (3, 10)
#: A codex's works hardly ever change: how long they are kept before they are asked for again.
WORKS_TTL = 180 * 24 * 60 * 60

_MARC = "{http://www.loc.gov/MARC21/slim}"
_SRU = "{http://www.loc.gov/zing/srw/}"

_NUMBER = re.compile(r"\s*\d+(?:\s*-\s*\d+)?\s*\)\s*")
_UNIT = r"(?:דפים|דף|עמודים|עמוד|עמ['\u05f3\u2019])"
_SIDE = r"(?:ע[\"\u05f4\u201d][אב]|[אבר](?![א-ת\"'\u05f3\u05f4]))"
_NUMBERED = rf"\[?\d+\]?(?:\s?{_SIDE})?"
#: A leaf counted in letters ("רנג"), or the other side of the leaf before it ("1א-ב").
_LETTERED = rf"\[?[א-ת]{{1,4}}\]?(?:\s?{_SIDE})?"
_TO, _AND = r"\s*[-\u2013]\s*", r"\s*[,;]\s*"
_LEAVES = rf"{_NUMBERED}(?:{_TO}{_NUMBERED})?(?:{_AND}{_NUMBERED}(?:{_TO}{_NUMBERED})?)*"
_ANY_LEAF = rf"(?:{_NUMBERED}|{_LETTERED})"
_ANY_LEAVES = rf"{_ANY_LEAF}(?:{_TO}{_ANY_LEAF})?(?:{_AND}{_ANY_LEAF}(?:{_TO}{_ANY_LEAF})?)*"
#: The note on every record that has a table or works: "for the contents and links to the items see below".
_SAYS_SO = "לתוכן וקישור לפריטים"
#: The leaves end at a colon; numbers may also end at the name itself ("דפים 4- 8 קיצור").
_PLACE = re.compile(rf"({_UNIT})\s*(?:({_ANY_LEAVES})\s*:|({_LEAVES})(?=\s|$))\s*")
#: "עמ' 1-:10 " was written for "עמ' 1-10: ": the colon stands before the number it follows.
_COLON_ASTRAY = re.compile(r"([-\u2013])\s*:\s*(\d+)(?=\s)")
_WORDS = re.compile(r"[^\W\d_]+")
#: "5 דף (דפים 72-76)": how many leaves, and then which.
_COUNTED = re.compile(rf"\s*\d+\s*{_UNIT}[\s.]*\(\s*({_UNIT}[^)]*)\)")
#: How many leaves, not which: "2 דף".
_HOW_MANY = re.compile(rf"\s*\d+\s*(?:{_UNIT})\s*\.?\s*")
#: NLI's own mark on a record, among its notes.
_MARK = re.compile(r"GNZ\d*\.?")
_RANGE = re.compile(r"(\d+)([אבר]?)(?:-(\d*)([אבר]?))?")

#: What a work's record says besides its name and its leaves: the key, the field and its subfields. In the order of
#: the subfields where it matters: "Bible. Deuteronomy \u2013 Commentaries".
_SAID = (("date", "260", "c"), ("date", "264", "c"), ("languages", "041", "a"), ("script", "958", "a"), ("people", "700", "ae"),
         ("subjects", "600", "atvx"), ("subjects", "630", "apnvx"), ("subjects", "650", "avxz"), ("subjects", "655", "a"),
         ("subjects", "967", "a"), ("subjects", "730", "apn"), ("also", "246", "a"), ("also", "740", "a"),
         ("notes", "500", "a"), ("notes", "340", "a"), ("notes", "544", "a"), ("colophon", "957", "a"),
         ("bibliography", "581", "a"), ("owner", "561", "a"))
#: A subject of every such record, that says nothing of the work.
_OF_THEM_ALL = "Cairo Genizah fragments"


@dataclass(frozen=True)
class Line:
    """A line of the contents. *pages*: where the work is, as the library counts it ("דף 29א-34ב"), '' where it
    does not say; *name*: the work, and often its author before it, as it is written, '' where only the leaves are."""
    name: str
    pages: str = ""


class Contents(NamedTuple):
    """*lines*: the table as it is written, *works*: the records of its works (``fetch_works``); *whole*: no more
    is to be asked for."""
    lines: tuple = ()
    works: tuple = ()
    whole: bool = True


# -- the lines ------------------------------------------------------------------------------------------

def _tidy_pages(leaves: str) -> str:
    leaves = re.sub(_TO, "-", leaves.strip())
    return re.sub(r"\s*([,;])\s*", r"\1 ", leaves)


def parse(line: Any) -> Optional[Line]:
    """A line of field 505; None for an empty one. What is not understood stays in the name."""
    text = " ".join(str(line or "").split())
    text = _NUMBER.sub("", text, count=1) if _NUMBER.match(text) else text
    if not text:
        return None
    place = _PLACE.match(_COLON_ASTRAY.sub(r"\1\2:", text, count=1)) if re.match(_UNIT, text) else None
    if place is None:
        return Line(text)
    return Line(place.string[place.end():], f"{place[1]} {_tidy_pages(place[2] or place[3])}")


def parsed(lines: Iterable) -> list:
    return [one for one in map(parse, lines or ()) if one is not None]


# -- the works ------------------------------------------------------------------------------------------

def _leaves(said: str) -> str:
    """The leaves of a line or of a work's extent, to compare: "דף 1", "דף 1א-ב", "1א-1ב דף." and "1א-1ב" are one,
    and so are "דף 97-98" and "דף 97א-98ב". '' where it only says how many they are."""
    if _HOW_MANY.fullmatch(said):
        return ""
    counted = _COUNTED.match(said)
    said = counted[1] if counted else said
    said = re.sub(_UNIT, " ", re.sub(r"\([^)]*\)?", " ", said))         # "(ספירת דפים מקורית: מח-נב)"
    said = _COLON_ASTRAY.sub(r"\1\2 ", said + " ")
    said = re.sub(r"ע[\"\u05f4\u201d]([אב])", r"\1", said)
    parts = []
    for part in re.split(r"[,;]", re.sub(r"[\s\[\].:]", "", said).replace("\u2013", "-")):
        whole = _RANGE.fullmatch(part)
        if whole:
            first, side, last, last_side = whole[1], whole[2], whole[3] or whole[1], whole[4] or ""
            if side == "א" and last_side == "ב":                            # from a leaf's face to a leaf's back
                side = last_side = ""
            part = f"{first}{side}-{last}{last_side}" if "-" in part and (first, side) != (last, last_side) else f"{first}{side}"
        parts.append(part)
    return ",".join(filter(None, parts))


def _numbers(leaves: str) -> set:
    """The leaves' numbers, for whether two places touch each other."""
    out: set = set()
    for part in leaves.split(","):
        ends = [int(number) for number in re.findall(r"\d+", part)]
        if ends:
            out.update(range(min(ends), min(max(ends), min(ends) + 2000) + 1))
    return out


def _words(text: str) -> Counter:
    return Counter(_WORDS.findall(re.sub(r"(?<=\w)[\"'\u05f3\u05f4\u2019\u201d](?=\w)", "", text)))


def _likeness(name: str, work: Mapping) -> float:
    """How much of the shorter of the two names is in the other; 0 to 1. A line has the author before the title."""
    line, title = _words(name), _words(work.get("title") or "")
    if not line or not title:
        return 0.0
    whole = title | _words(work.get("author") or "")
    return max(sum((line & said).values()) / min(sum(line.values()), sum(said.values())) for said in (title, whole))


def _same_name(name: str, work: Mapping) -> bool:
    """The line says the title, and nothing that is neither in it nor the author's name."""
    line, title = _words(name), _words(work.get("title") or "")
    return bool(title) and not (title - line) and not (line - title - _words(work.get("author") or ""))


def matched(lines: list, works: Iterable[Mapping]) -> list:
    """The number of each line's own record, '' where it is not sure which it is.

    A work on the leaves of one line, which no other line and no other work has, is that line's whatever the two
    are called: the names often differ. Where several share the leaves, the names tell them apart. Then the works
    that only begin where the line does ("14א" and "14א-15א"), and then on the same leaf ("121" and "121ב-126ב"), where
    the names are alike; and last a name that is the same, unless the leaves contradict it."""
    works, out = [one for one in works if one.get("sys_id")], [""] * len(lines)
    places = [_leaves(line.pages) for line in lines]
    of_works = [_leaves(one.get("pages") or "") for one in works]
    free = set(range(len(works)))

    def give(line: int, work: int) -> None:
        out[line] = works[work]["sys_id"]
        free.discard(work)

    def by_place(of_line: list, of_work: list, *, named: bool) -> None:
        for place in dict.fromkeys(filter(None, of_line)):
            here = [at for at, one in enumerate(of_line) if one == place and not out[at]]
            there = [at for at, one in enumerate(of_work) if one == place and at in free]
            if len(here) == len(there) == 1 and not named:
                give(here[0], there[0])
                continue
            like = {(a, b): _likeness(lines[a].name, works[b]) for a in here for b in there}
            for (a, b), much in like.items():
                others = [one for (x, y), one in like.items() if (x == a) != (y == b)]
                if much >= 0.5 and all(much > one for one in others):
                    give(a, b)

    by_place(places, of_works, named=False)
    for begins in (r"[^-,]*", r"\d*"):
        by_place(*([re.match(begins, one)[0] for one in all_] for all_ in (places, of_works)), named=True)
    for at, line in enumerate(lines):
        if out[at]:
            continue
        named = [work for work in free if _same_name(line.name, works[work])]
        alike = [one for one, other in enumerate(lines) if not out[one] and other.name == line.name]
        if len(named) == len(alike) == 1:
            mine, its = _numbers(places[at]), _numbers(of_works[named[0]])
            if not mine or not its or mine & its:
                give(at, named[0])
    return out


def listed(contents: Contents) -> list:
    """The table with the record of each work: (``Line``, its number or ''). Of a codex without a table, its works
    in the order of their leaves; those that do not say which are last."""
    lines = parsed(contents.lines)
    if lines:
        return list(zip(lines, matched(lines, contents.works)))

    def place(work: Mapping) -> tuple:
        leaves = _leaves(work.get("pages") or "")
        return min(_numbers(leaves), default=10 ** 6), leaves
    return [(Line(": ".join(filter(None, (work.get("author", "").strip(" ,"), work.get("title")))), (work.get("pages") or "").strip(" .")),
             work["sys_id"]) for work in sorted(contents.works, key=place)]


def _of_catalogue(url: str) -> bool:
    from shared.puzzle_image_service import canonical_request_url
    parsed_url = canonical_request_url(url)
    return parsed_url is not None and parsed_url.scheme == "https" and parsed_url.hostname == CATALOGUE_HOST


def _full(record: ET.Element) -> dict:
    """What the record says of its work, by the keys of ``_SAID``, and ``links``: [what it leads to, the address]."""
    out: dict = {}

    def fields(tag: str) -> list:
        return [[(one.get("code"), " ".join(one.text.split())) for one in field.findall(f"{_MARC}subfield") if one.text and one.text.strip()]
                for field in record.findall(f"{_MARC}datafield[@tag='{tag}']")]
    for key, tag, codes in _SAID:
        for field in fields(tag):
            if tag == "041":
                out.setdefault(key, []).extend(text for code, text in field if code == "a")
                continue
            said = " ".join(f"({text.strip('()')})" if tag == "700" and code == "e" else f"\u2013 {text}" if code in "vxz" else text
                            for code, text in field if code in codes)
            if said and not said.startswith(_OF_THEM_ALL) and not _MARK.fullmatch(said):
                out.setdefault(key, []).append(said)
    links = [[re.sub(r",?\s*click here\s*$", "", dict(field).get("z", "")), dict(field).get("u", "")] for field in fields("856")]
    links = [one for one in links if one[1].startswith(("https://", "http://"))]
    return {**out, **({"links": links} if links else {})}


def works_of(xml: str, sys_id: str) -> Optional[list]:
    """The works of the codex *sys_id* in the catalogue's answer; None when it is no answer about it."""
    root = ET.fromstring(xml)
    if root.find(f"{_SRU}numberOfRecords") is None:
        return None
    works, itself = [], False
    for record in root.iter(f"{_MARC}record"):
        def said(tag: str, code: str) -> list:
            found = record.findall(f"{_MARC}datafield[@tag='{tag}']/{_MARC}subfield[@code='{code}']")
            return [" ".join(one.text.split()) for one in found if one.text and one.text.strip()]
        number = (record.findtext(f"{_MARC}controlfield[@tag='001']") or "").strip()
        itself = itself or number == sys_id
        if number != sys_id and sys_id in said("773", "w") and CORPUS_SYS_ID_RE.fullmatch(number):
            works.append({"sys_id": number, "title": " ".join(said("245", "a")[:1] + said("245", "b")[:1]),
                          "author": " ".join(said("100", "a")[:1]), "pages": " ".join(said("300", "a")[:1]), **_full(record)})
    return works if works or itself else None


def fetch_works(sys_id: str, *, session: Any = None) -> Optional[list]:
    """The records of the works of the codex *sys_id*: ``[{sys_id, title, author, pages, ..}]`` and what ``_full``
    gives, [] where it has none; None when the catalogue did not answer. Blocking: one request, counted by the host's circuit breaker."""
    if not CORPUS_SYS_ID_RE.fullmatch(str(sys_id or "")):
        return None
    from shared.puzzle_image_service import get_with_checked_redirects
    url = CATALOGUE_URL + "?" + urlencode({
        "version": "1.2", "operation": "searchRetrieve", "recordSchema": "marcxml",
        "maximumRecords": MOST_WORKS, "query": f"alma.all_for_ui={sys_id}"})
    try:
        answer = guarded_get(url, path="codex_works", only_host=CATALOGUE_HOST, headers=Config.HTTP_HEADERS, timeout=TIMEOUT,
                             getter=partial(get_with_checked_redirects, session=session, allowed=_of_catalogue))
        works = works_of(answer.content.decode("utf-8"), sys_id) if answer.status_code == 200 else None
    except Exception as e:  # noqa: BLE001 -- the table stands without them
        logger.info("The works of %s were not found out: %s", sys_id, e)
        return None
    return works


# -- kept, and asked for ---------------------------------------------------------------------------------

def _works_kept(sys_id: str) -> Optional[store.StoredAnswer]:
    return store.metadata_store_get("works", sys_id, ttl_seconds=WORKS_TTL)


def _those(answer: Optional[store.StoredAnswer]) -> tuple:
    return tuple(answer.payload.get("works") or ()) if answer is not None else ()


def _records_of(sys_id: str) -> tuple:
    """The manuscript's records, the one asked about first: the first that has the table has it for both."""
    return tuple(filter(None, (sys_id, same_manuscript.also(sys_id))))


def _tells(record: Mapping) -> bool:
    """Whether the record says that it has a table or works."""
    return any(_SAYS_SO in str(note) for note in record.get("notes") or ())


def lines_of(record: Mapping) -> Optional[list]:
    """The lines of the table that a record has, [] where it has none. None where that is not known: nothing was
    read, or it was read without its table (by an earlier version) and says that there is one."""
    lines = record.get("contents")
    if lines is None and record and not _tells(record):
        return []
    return lines


def _on_disk(sys_id: str) -> tuple:
    """(the lines on disk, as ``lines_of`` has them, whether that is sure, whether the record says that it has works)."""
    record = store.metadata_store_get("marc", sys_id)
    if record is None:
        return None, False, False
    lines, told = lines_of(record.payload), _tells(record.payload)
    return lines, record.fresh and lines is not None, told


def kept(sys_id: str, record: Optional[Mapping] = None) -> Contents:
    """What is known of the contents without asking anyone. *record*: the manuscript's own, where it is at hand."""
    whole = True
    for of in _records_of(sys_id):
        own = record or {} if of == sys_id else {}
        on_disk, sure, told = _on_disk(of)
        lines, told = lines_of(own), told or _tells(own)
        if lines is None:
            lines, whole = on_disk, whole and sure
        if lines or told:
            works = _works_kept(of)
            return Contents(tuple(lines or ()), _those(works), whole and works is not None and works.fresh)
    return Contents(whole=whole)


def ask(records: Any, sys_id: str, record: Optional[Mapping] = None) -> Contents:
    """The same with what the library says now. *records*: the ``MetadataManager``. Blocking; what the library does
    not answer is as it was kept, and is not to be asked for again until the manuscript is next opened."""
    for of in _records_of(sys_id):
        own = record or {} if of == sys_id else {}
        lines, sure, told = _on_disk(of)
        if lines_of(own) is not None:
            lines, sure = lines_of(own), True
        if not sure:
            own = records.fetch_marc_data(of, contents=True) or {}
            lines = own.get("contents")
        told = told or _tells(own)
        if lines or told:
            break
    else:
        return Contents()
    known = _works_kept(of)
    works = _those(known)
    if known is None or not known.fresh:
        found = fetch_works(of)
        if found is not None:
            store.metadata_store_put("works", of, 1, {"works": found, "asked": True})      # none is an answer too
            works = tuple(found)
    return Contents(tuple(lines or ()), works)
