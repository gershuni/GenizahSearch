# -*- coding: utf-8 -*-
"""A manuscript's bibliography as one list: each publication once, whichever of the two lists has it.

The Friedberg list (``FjmsService.get_bibliography``) has a row for every mention, so a book that prints
the manuscript on one page and mentions it on another is two rows, and an article is sometimes entered
twice, by its Hebrew name and by its English one. Ktiv's list (the MARC record's 581 fields) is lines of
text, most of them the same publications again. ``publications`` puts them together.

The rule is to join only what is surely one publication, and to lose nothing: an entry with no sure
partner stays on its own, a page only one list has is added to the publication, and the names an entry
was joined under are kept (``Publication.names``). Comparing is by letters alone; what is shown is as the
lists have it, with the letters it lost and in the reader's language where the article has a name in it
(``shared/bibliography_names.py``).

Pure data: no user interface, no network.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from typing import Iterable, Optional

from shared.bibliography_names import other as in_the_other_language
from shared.fjms_service import _parse_marc_bib_string, strip_marc_annotation_suffix

#: The two lists, as ``Publication.lists`` names them.
FRIEDBERG, KTIV = "friedberg", "ktiv"
#: What a publication does with the manuscript, the most useful first: the order of the list.
TEXT, DISCUSSION, INDEX, MENTIONED = "text", "Discussion", "Index", "Mentioned"
KINDS = (TEXT, DISCUSSION, INDEX, MENTIONED)
#: The share of a name's words that must be in a line of Ktiv's for the two to be one publication.
NAME_SHARE = 0.7
#: The fewest letters by which a book's short name ("AJAM-OS") is told in a line.
SHORT_NAME = 5

#: Journals whose one year in the Friedberg list is the one they began in, whatever the article ("Tarbut"
#: is where the list has some of Tarbiz's and Zion's articles, by their English names).
BEGAN = {"תרביץ": "1930", "tarbiz": "1930", "ציון": "1930-1936", "zion": "1930-1936", "פעמים": "1979", "peamim": "1979",
         "קתדרה": "1976", "cathedra": "1976", "תרבות": "1844", "tarbut": "1844"}

_NOT_LETTERS = re.compile(r"[\W_]+")
_WORD = re.compile(r"[^\W\d_]{2,}")
_NUMBER = re.compile(r"\d+")
#: "עמוד 15-16": the numbers after it are pages; a Hebrew numeral is letters, compared as they stand.
_PAGES_AT = re.compile(r"עמ(?:וד(?:ים)?|['\u2019\u05f3])\s*(.*)$", re.DOTALL)


#: What a loading of the list left in its remarks ("Patch 20 Oct 2018_101218.xml rec-number:16258;").
_LOADED = re.compile(r"[^;\n]*\.xml\s+rec-number:\s*\d+\s*;?")
_ADDRESS = re.compile(r"https?://[^\s;]+")
#: Addresses that open for one library's readers, or opened for a day.
_NOT_FOR_ALL = ("serialssolutions", "expires=", "accountid=", "clientId=", ".idm.", "ezproxy")


def _remark(value) -> tuple:
    """A remark of the list as (what a reader is told, the addresses in it)."""
    told, addresses = [], []
    for part in _LOADED.sub("", _filled(value)).split(";;"):
        part = part.strip(" ;\r\n")
        if part.startswith("urls:"):
            addresses += [one for one in _ADDRESS.findall(part) if not any(mark in one for mark in _NOT_FOR_ALL)]
            continue
        part = part.removeprefix("notes:").strip()
        if len(part) > 2:                       # "Pf", "Pp": a library's code
            told.append(part)
    return "\n".join(told), addresses


def _filled(value) -> str:
    text = "" if value is None else str(value).strip()
    return "" if text in ("None", "0", "unknown", "Unknown") else text


def _key(text: str) -> str:
    return _NOT_LETTERS.sub("", text or "").casefold()


def _page_key(text: str) -> str:
    """A page reference, for comparing: "88 (INDEX)" is "88 (index)", and "1-2" is not "12"."""
    return " ".join(re.findall(r"[^\W_]+|[-/]", (text or "").casefold().replace("\u2013", "-")))


def _words(text: str) -> set:
    return set(_WORD.findall((text or "").casefold()))


def _surnames(text: str) -> set:
    """"Sokoloff, Michael & Yahalom, Joseph": {"sokoloff", "yahalom"}."""
    out = set()
    for person in re.split(r"\s*(?:&|;)\s*", text or ""):
        name = _key(person.split(",")[0])
        if name:
            out.add(name)
    return out


def exists(value) -> bool:
    """Whether a transcription or a translation is there ("Partial", "Full"), from either list."""
    return bool(_filled(value))


@dataclass
class Publication:
    """A book or an article, and where it speaks of the manuscript."""
    author_he: str = ""
    author_en: str = ""
    article: str = ""
    title_he: str = ""
    title_en: str = ""
    year: str = ""
    volume: str = ""
    #: {kind: [pages]}: Discussion, Index or Mentioned, each page once.
    pages: dict = field(default_factory=dict)
    transcription: str = ""
    translation: str = ""
    lists: list = field(default_factory=list)
    #: Other names the same publication was entered under.
    names: list = field(default_factory=list)
    notes: list = field(default_factory=list)
    addresses: list = field(default_factory=list)       # where it can be read
    _containers: set = field(default_factory=set, repr=False)
    _page_keys: set = field(default_factory=set, repr=False)
    _short_names: set = field(default_factory=set, repr=False)
    _dated: str = field(default="", repr=False)         # the list's date of the article
    _lines: list = field(default_factory=list, repr=False)      # Ktiv's that were put in it
    _articles: set = field(default_factory=set, repr=False)     # the article's names, in both languages
    _span: tuple = field(default=(), repr=False)        # the article's first and last page

    def author(self, hebrew: bool) -> str:
        return (self.author_he or self.author_en) if hebrew else (self.author_en or self.author_he)

    def title(self, hebrew: bool) -> str:
        """The book or the journal."""
        return (self.title_he or self.title_en) if hebrew else (self.title_en or self.title_he)

    def name(self, hebrew: bool) -> str:
        """What it is known by: the article, or the book."""
        return self.article or self.title(hebrew)

    @property
    def numbered(self) -> bool:
        """Its volume has a number, and is not only a year."""
        return _volume(self.volume)[0] is not None

    @property
    def kind(self) -> str:
        if exists(self.transcription):
            return TEXT
        return next((kind for kind in (DISCUSSION, INDEX) if kind in self.pages), MENTIONED)

    def all_pages(self) -> list:
        once: dict = {}
        for page in (page for pages in self.pages.values() for page in pages):
            once.setdefault(_page_key(page), page)
        # "90-91" says nothing beside "63, 90-91".
        parts = {key: {_page_key(part) for part in page.split(",")} for key, page in once.items()}
        return [page for key, page in once.items() if not any(parts[key] < more for more in parts.values())]

    def searched(self) -> str:
        """All its words, for a filter."""
        return " ".join((self.author_he, self.author_en, self.article, self.title_he, self.title_en, self.year,
                         *self.names, *self.notes, *self.all_pages())).casefold()

    # -- putting together -----------------------------------------------------------------------

    def _add_page(self, kind: str, page: str) -> None:
        kind = kind or MENTIONED
        self.pages.setdefault(kind, [])
        if page and _page_key(page) not in map(_page_key, self.pages[kind]):          # "740 (index)", "740 (INDEX)"
            self.pages[kind].append(page)
        if page:
            self._page_keys.add(_page_key(page))

    def _take(self, name: str, value: str) -> None:
        if value and not getattr(self, name):
            setattr(self, name, value)

    def _more(self, name: str, value) -> None:
        """A whole transcription is more than a part of one, and a part more than its existence."""
        order = ("", "Exists", "Partial", "Full")
        rank = {text: at for at, text in enumerate(order)}
        value = _filled(value)
        if rank.get(value, 1 if value else 0) > rank.get(getattr(self, name), 0):
            setattr(self, name, value)


_ROMAN = re.compile(r"(?i)(?=[ivxlc])(c{0,3})(xc|xl|l?x{0,3})(ix|iv|v?i{0,3})")
_ROMAN_VALUES = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}
_LETTERS_VALUES = {letter: value for value, letters in {
    1: "א", 2: "ב", 3: "ג", 4: "ד", 5: "ה", 6: "ו", 7: "ז", 8: "ח", 9: "ט", 10: "י", 20: "כך", 30: "ל", 40: "מם", 50: "נן",
    60: "ס", 70: "ע", 80: "פף", 90: "צץ", 100: "ק", 200: "ר", 300: "ש", 400: "ת"}.items() for letter in letters}


def _volume(text: str) -> tuple:
    """A row's "volume" as (its number, the years in it): "2003, 23(=NS 8)" is (23, {"2003"}), and "XVI" and
    "טז" are both 16. The number is None where there is only a year, or nothing that can be read."""
    text = re.sub(r"['\"\u05f3\u05f4\u2019]", "", text or "")
    text = re.sub(r"(?<!\d)((?:1[5-9]|20)\d\d)[-\u2013]\d\d?(?!\d)", r"\1", text)      # "1987-89", "1962-3"
    years = set(re.findall(r"(?<!\d)(?:1[5-9]|20)\d\d(?!\d)", text))
    for word in re.findall(r"\d+|[^\W\d_]+", text):
        if word.isdigit():
            if word not in years:
                return int(word), years
        elif _ROMAN.fullmatch(word):
            values = [_ROMAN_VALUES[letter] for letter in word.lower()]
            return sum(-one if any(later > one for later in values[at + 1:at + 2]) else one
                       for at, one in enumerate(values)), years
        elif len(word) <= 3 and all(letter in _LETTERS_VALUES for letter in word):
            number = sum(map(_LETTERS_VALUES.get, word))
            if number < 300:                        # from 300 on it is a year: "תשמ"
                return number, years
    return None, years


def _volumes_agree(one: str, other: str) -> Optional[bool]:
    """False: two volumes of a work, whose pages must not be put together. None: not known."""
    if _key(one) == _key(other):
        return True
    (number, years), (other_number, other_years) = _volume(one), _volume(other)
    if number is not None and other_number is not None:
        return number == other_number
    return True if years & other_years else None


def _authors_agree(one: Publication, he: str, en: str) -> Optional[bool]:
    """True: an author in common, or neither names one. False: different authors. None: not known."""
    compared = False
    for mine, theirs in ((one.author_he, he), (one.author_en, en)):
        a, b = _surnames(mine), _surnames(theirs)
        if a and b:
            if a & b:
                return True
            compared = True
    if compared:
        return False
    return True if not (one.author_he or one.author_en or he or en) else None


def _article_keys(article: str) -> set:
    return {key for key in (_key(article), _key(in_the_other_language(article))) if key}


def _is_the_same(one: Publication, row: dict) -> bool:
    year = _filled(row.get("title_year"))
    if one.year and year and one.year != year:
        return False
    agree = _authors_agree(one, _filled(row.get("article_author_heb")), _filled(row.get("article_author_eng")))
    if agree is False:
        return False
    article = _article_keys(_filled(row.get("article_name")))
    volumes = _volumes_agree(one.volume, _row_volume(row))
    named, together = _containers(row), bool(_containers(row) & one._containers)
    if article & one._articles:
        # In another volume it is the article's next part, and in another journal or book a reprint, each
        # with its own pages. Where the pages meet, one article was entered twice, its volume or its
        # journal in two ways ("2006, 53" and "2006, 531").
        apart = volumes is False or bool(named and one._containers and not together)
        return not apart or bool(_page_marks(_row_page(row)) & _page_marks(" ".join(one.all_pages())))
    if not together:
        return False
    if volumes is False:
        return False
    if _page_key(_filled(row.get("mention_page"))) in one._page_keys:     # the same page of the same journal
        return True
    return volumes is True and agree is True and not article and not one.article


def _row_volume(row: dict) -> str:
    """The volume the row speaks of; none where it only says again when the work came out."""
    said = _filled(row.get("volume")) or _filled(row.get("journal_date"))
    number, years = _volume(said)
    return "" if number is None and years and years <= _volume(_filled(row.get("title_year")))[1] else said


def _row_page(row: dict) -> str:
    first, last = _filled(row.get("from_page")), _filled(row.get("to_page"))
    return _filled(row.get("mention_page")) or (f"{first}\u2013{last}" if first and last and first != last else first)


def _containers(row: dict) -> set:
    return {key for key in map(_key, (_filled(row.get(name)) for name in (
        "running_title_heb", "running_title", "title_acronym_heb", "title_acronym"))) if key}


def _put(one: Publication, row: dict) -> None:
    article = _filled(row.get("article_name")).strip(" .")
    if article and one.article and _key(article) != _key(one.article) and article not in one.names:
        one.names.append(article)
    one._take("article", article)
    one._articles |= _article_keys(article)
    first, last = _filled(row.get("from_page")), _filled(row.get("to_page"))
    if article and first.isdigit() and last.isdigit():
        one._span = one._span or (int(first), int(last))
    one._take("author_he", _filled(row.get("article_author_heb")))
    one._take("author_en", _filled(row.get("article_author_eng")))
    one._take("title_he", _filled(row.get("running_title_heb")) or _filled(row.get("title_acronym_heb")))
    one._take("title_en", _filled(row.get("running_title")) or _filled(row.get("title_acronym")))
    one._take("year", _filled(row.get("title_year")))
    one._take("volume", _row_volume(row))
    one._take("_dated", _filled(row.get("journal_date")))
    one._containers |= _containers(row)
    one._short_names |= {_key(_filled(row.get(name))) for name in ("title_acronym_heb", "title_acronym")} - {""}
    one._add_page(_filled(row.get("mention_type")), _row_page(row))
    one._more("transcription", row.get("transcription_type"))
    one._more("translation", row.get("translation_type"))
    for name in ("comment", "note_for_display"):
        note, addresses = _remark(row.get(name))
        if note and note not in one.notes:
            one.notes.append(note)
        one.addresses += [address for address in addresses if address not in one.addresses]
    if FRIEDBERG not in one.lists:
        one.lists.append(FRIEDBERG)


def _within(one: Publication, article: Publication) -> bool:
    """The pages of *one* are pages that *article* speaks on, or pages of the article itself."""
    marks = {mark for page in one.all_pages() for mark in _page_marks(page)}
    if not marks:
        return False
    if marks <= {mark for page in article.all_pages() for mark in _page_marks(page)}:
        return True
    return bool(article._span) and all(mark.isdigit() and article._span[0] <= int(mark) <= article._span[1] for mark in marks)


def _far_apart(some: set, others: set) -> bool:
    """Years of two publications. One year is not far: the list has one book by the year of its title page and
    by the year it came out."""
    return bool(some and others) and min(abs(a - b) for a in some for b in others) > 1


def _of_other_years(one: Publication, other: Publication) -> bool:
    """By the years of their volumes where both have them, or by all the years they have: a journal's rows may
    have the year it began in, and a book's volumes came out each in its own."""
    volumes = [_years(p.volume) | _years(p._dated) for p in (one, other)]
    return _far_apart(*volumes) or _far_apart(*(years | _years(p.year) for years, p in zip(volumes, (one, other))))


def _join_the_unnamed(out: list) -> list:
    """The list has some articles in two rows: one by name, and one of the journal, the author and the page alone.
    Such a row is put in the one article of that author, in that journal or book, that has the page; where two
    have it, or none, or it is of other years, it stays."""
    left = []
    for one in out:
        fits = [] if one.article or not one._containers else [
            article for article in out if article.article and one._containers & article._containers
            and _authors_agree(article, one.author_he, one.author_en) and (one.author_he or one.author_en)
            and _volumes_agree(article.volume, one.volume) is not False and not _of_other_years(article, one)
            and _within(one, article)]
        if len(fits) != 1:
            left.append(one)
            continue
        [article] = fits
        for kind, pages in one.pages.items():
            for page in pages or [""]:
                article._add_page(kind, page)
        article._more("transcription", one.transcription)
        article._more("translation", one.translation)
        for name in ("author_he", "author_en", "title_he", "title_en", "volume", "_dated"):
            article._take(name, getattr(one, name))
        for name in ("notes", "addresses"):
            getattr(article, name).extend(more for more in getattr(one, name) if more not in getattr(article, name))
    return left


#: Where a line of Ktiv's says when the book came out: "(2004), עמוד 88", "(תשס\"ד)- עמוד 9", "1981 עמוד 62".
_YEAR_AT = re.compile(r"(?:\(([^()]*)\)|(?<!\d)((?:1[5-9]|20)\d\d(?:[-\u2013]\d+)?))[\s,\-\u2013]*עמ")
_YEARS = re.compile(r"(?<!\d)((?:1[5-9]|20)\d\d)(?:[-/\u2013](\d{4}|\d\d?)(?!\d))?(?!\d)")
_NOTE = re.compile(r"(?i)\bnotes?\s*\d+(?:[-/\u2013]\d+)?")


def _years(text: str) -> set:
    """All the years it names: "1967-1993" and "1991-92" with those between, and the two that "תשס\"ד" is."""
    out: set = set()
    for first, last in _YEARS.findall(text or ""):
        out.update(range(int(first), max(int(first), int(first[:len(first) - len(last)] + last)) + 1))
    for word in re.findall(r"[\u05d0-\u05ea]+", re.sub(r"['\"\u05f3\u05f4\u2019\u201d]", "", text or "")):
        values = [_LETTERS_VALUES.get(letter, 0) for letter in word.removeprefix("ה")]
        if 500 <= sum(values) < 800 and values == sorted(values, reverse=True):
            out |= {sum(values) + 1239, sum(values) + 1240}
    return out


def _years_of_a_line(line: str) -> set:
    """When a line of Ktiv's says the book came out. In one that lost its zeros "24" is 2004 or 2040."""
    at = _YEAR_AT.search(line)
    said = (at.group(1) or at.group(2) or "").strip() if at else ""
    if said.isdigit() and len(said) < 4 and "0" not in line:
        return {year for year in range(1800, 2100) if str(year).replace("0", "") == said}
    return _years(said)


def _another_edition(one: Publication, line: str) -> bool:
    """The line's book came out in another year than *one*. Not asked of an article: its year in the
    Friedberg list is often the one its journal began in."""
    mine, theirs = _years(one.year) | _years(one.volume), _years_of_a_line(line)
    return not one.article and _far_apart(mine, theirs)


def _share(name: str, words: set) -> float:
    mine = _words(name)
    return len(mine & words) / len(mine) if mine else 0.0


def _fit(one: Publication, line: str, words: set, pages: set) -> Optional[tuple]:
    """``_is_in``, less another edition of the book: its pages are its own. Where the page is the same it
    is one reference, dated by a reprint or by the first volume of the work; the edition of the line's
    own year is still the better fit."""
    fit = _is_in(one, line, words, pages)
    if fit is None or not _another_edition(one, line):
        return fit and (True, *fit)
    at = _PAGES_AT.search(line)
    told = _page_marks(_NOTE.sub("", strip_marc_annotation_suffix(at.group(1)))) if at else pages
    mine = {mark for page in one.all_pages() for mark in _page_marks(_NOTE.sub("", page))}
    return (False, *fit) if told & (mine if "0" in line else {mark.replace("0", "") for mark in mine}) else None


def _article_names(one: Publication) -> list:
    return [name for name in (one.article, *one.names, in_the_other_language(one.article)) if name]


def _is_in(one: Publication, line: str, words: set, pages: set) -> Optional[tuple]:
    """How well *one* fits a line of Ktiv's, or None when it is not surely it."""
    volume, named = _volume(one.volume)[0], _volume_named(line)
    if volume is not None and named is not None and volume != named:
        return None
    article = max((_share(name, words) for name in _article_names(one)), default=0.0)
    title = max((_share(name, words) for name in (one.title_he, one.title_en)), default=0.0)
    if any(len(short) >= SHORT_NAME and short in _key(line) for short in one._short_names):
        title = 1.0
    known = _surnames(one.author_he) | _surnames(one.author_en)
    letters = _key(line)
    author = any(len(name) > 1 and name in letters for name in known)
    if known and not author:
        return None
    page = bool(pages & _marks_of(one, line))
    if article >= NAME_SHARE and (author or page):
        return None if not page and title < NAME_SHARE and _is_elsewhere(one, line) else (page, article, title)
    if title < NAME_SHARE:
        return None
    long_name = max(len(_words(one.title_he)), len(_words(one.title_en))) > (1 if title == 1.0 else 2)
    # The journal alone is not the article, and a book of one common word is not a book.
    whole = author and long_name and not one.article and (volume is None or volume == named or not pages)
    if page and (author or long_name) or whole:
        return page, article, title
    # A catalogue with no author and no page in either list: its whole name is what there is.
    if title == 1.0 and long_name and not (known or one.article or pages):
        return page, article, title
    return None


#: Words of a line that are no part of a journal's name or a book's.
_NO_NAME = {"pp", "no", "nos", "vol", "כרך", "חוברת", "מס"}


def _is_elsewhere(one: Publication, line: str) -> bool:
    """The line gives the article a page of its own in another journal or book: a reprint, as in
    ``_is_the_same``. A line that names neither ("Halper, Descriptive Catalogue, 1924, no. 436") is not one."""
    if not (one._containers and one.all_pages() and _filled(_parse_marc_bib_string(line).get("pages"))):
        return False
    line = strip_marc_annotation_suffix(line).casefold()
    at = _PAGES_AT.search(line)
    line = line[:at.start()] if at else line
    article = _words(" ".join(_article_names(one)))
    # From where the article's name begins: a first name before it may be spelled in another way.
    begins = min((word.start() for word in _WORD.finditer(line) if word.group() in article), default=0)
    known = _words(" ".join((one.title_he, one.title_en, one.author_he, one.author_en)))
    return bool(_words(line[begins:]) - article - known - _NO_NAME)


#: "V. 3- The Family", "כרך ב".
_VOLUME_AT = re.compile(r"(?:\bV(?:ol)?\.|\bכרך)\s*([^\W_]+)")


def _volume_named(line: str) -> Optional[int]:
    at = _VOLUME_AT.search(line)
    return _volume(at.group(1))[0] if at else None


def _page_marks(text: str) -> set:
    """The numbers of a page reference, a Hebrew numeral among them ("15-16": {"15", "16"}; "מח")."""
    marks = set(_NUMBER.findall(text or ""))
    return marks or {word for word in re.findall(r"[\u05d0-\u05ea]{1,3}", text or "")}


def _marks_of(one: Publication, line: str) -> set:
    """The page numbers of *one*, as *line* would have them: most of Ktiv's lines have lost every zero
    ("402-3" is "42-3" there, and 1980 is 198)."""
    marks = {mark for key in one.all_pages() for mark in _page_marks(key)}
    return marks if "0" in line else {mark.replace("0", "") for mark in marks}


def _with_its_letters(name: str, line: str) -> str:
    """A name that lost letters ("Hama?ranut"), as a line of Ktiv's has it whole. A "?" with no letter after it
    is a question's."""
    if not re.search(r"\?(?=[^\W\d_])", name):
        return name
    found = re.search("".join(r"[^\W\d_]?" if one == "?" else re.escape(one) for one in name), line, re.IGNORECASE)
    return found.group() if found else name


def _put_line(one: Publication, line: str) -> None:
    one._lines.append(line)
    one.article = _with_its_letters(one.article, line)
    read = _parse_marc_bib_string(line)
    page, kind = _filled(read.get("pages")), read.get("mention_type") or MENTIONED
    if page and not _page_marks(page) <= _marks_of(one, line):
        one._add_page(kind, page)
    elif kind != MENTIONED:                      # it says more of a page that is there already
        one.pages.setdefault(kind, [])
    one._more("transcription", read.get("transcription"))
    one._more("translation", read.get("translation"))
    if KTIV not in one.lists:
        one.lists.append(KTIV)


def _of_a_line(line: str) -> Publication:
    """A publication only Ktiv has: its line as it is, less the note at its end, which is told apart."""
    read = _parse_marc_bib_string(line)
    one = Publication(article=strip_marc_annotation_suffix(line), year="", lists=[KTIV])
    one.pages[read.get("mention_type") or MENTIONED] = []
    one._more("transcription", read.get("transcription"))
    one._more("translation", read.get("translation"))
    return one


_A_YEAR = r"((?:1[5-9]|20)\d\d(?:[-/\u2013]\d{1,4})?)"
#: The year at the head of a volume or a date, or at its end: "2016, 81", "1998b", "1998 (תשנ"ח)"; "Jul.-Dec., 1894".
_YEAR_FIRST = re.compile(rf"\s*>?\s*{_A_YEAR}(?!\d)[a-z]?(?:\s*\([^()\da-zA-Z]*\))?\s*(?:,\s*|$)")
_YEAR_LAST = re.compile(rf"(?:^|[\s,]+)\(?{_A_YEAR}\)?\s*$")
_IN_A_LINE = re.compile(rf"\(([^()]*)\)|(?<!\d){_A_YEAR}(?!\d)")


def _year_apart(text: str) -> tuple:
    """"2016, 81" as (its year, the rest): ("2016", "81")."""
    for pattern in (_YEAR_FIRST, _YEAR_LAST):
        found = pattern.search(text) if pattern is _YEAR_LAST else pattern.match(text)
        if found:
            return found.group(1), (text[:found.start()] + text[found.end():]).strip()
    found = _YEARS.search(text)
    return (found.group() if found else ""), text


def _said(years: set) -> str:
    """"תשמ"ד" is "1983-1984"; nothing where it is not one year or two."""
    first, last = min(years, default=0), max(years, default=0)
    return "" if not years or last - first > 2 else str(first) if first == last else f"{first}-{last}"


def _year_in_a_line(line: str, since: int) -> str:
    """The year of an article in a line of Ktiv's: "פעמים, 18 (תשמ"ד)- עמוד 7", "תרביץ, 1975, 45 עמוד 69". In a
    line that lost its zeros "198" is 1980 where the journal is not so old as 1908."""
    at = _PAGES_AT.search(line)
    before = line[:at.start()] if at else line
    for in_brackets, bare in reversed(_IN_A_LINE.findall(before)):
        found = _YEARS.search(in_brackets)
        marked = re.search(r"[\u05d0-\u05ea][\"'\u05f3\u05f4\u2019\u201d]+[\u05d0-\u05ea]", in_brackets)      # "(תקעז)" is an issue's number
        said = bare or (found.group() if found else _said(_years(in_brackets)) if marked else "")
        if said:
            return said
    lost = re.search(r"(?:\((\d{2,3})\)|(?<!\d)(19\d|2\d\d))[\s,\-\u2013]*$", before)
    if not lost or "0" in line:
        return ""
    return _said({year for year in range(since, date.today().year + 1)
                  if str(year).replace("0", "") == (lost.group(1) or lost.group(2))})


def _give_its_year(one: Publication) -> None:
    """An article's year is its own: the volume's, or the list's date of it, before the year of the book or
    the journal it is in. Where that one is only when the journal began, it is Ktiv's, or none."""
    began = next((year for year in (BEGAN.get(_key(title.split(":")[0])) for title in (one.title_he, one.title_en))
                  if year and year == one.year), "")
    if not (one.article or began):
        return
    of_the_whole = "" if began else one.year
    hebrew = _years(one.volume) or _years(one._dated)
    year, one.volume = _year_apart(one.volume)
    year = year or _year_apart(one._dated)[0]
    if not year and not (hebrew and _years(of_the_whole) & hebrew):
        year = _said(hebrew)
    since = int(began[:4]) if began else 1850
    one.year = year or of_the_whole or next(filter(None, (_year_in_a_line(line, since) for line in one._lines)), "")


def _in_its_language(one: Publication, hebrew: bool) -> None:
    """The article by its name in the reader's language, where it has one; the other name is kept beside it."""
    def is_so(name: str) -> bool:
        return bool(re.search("[\u05d0-\u05ea]", name)) == hebrew

    if not one.article or is_so(one.article):
        return
    known = [name for name in one.names if is_so(name)] or [in_the_other_language(one.article)]
    if known[0]:
        one.article, one.names = known[0], [one.article, *(name for name in one.names if name != known[0])]


def publications(friedberg: Iterable[dict], ktiv: Iterable[str] = (), hebrew: bool = True) -> list:
    """Every publication once, those that print the text first, then by author. *friedberg*: the rows of
    ``FjmsService.get_bibliography``; *ktiv*: the MARC record's bibliography lines."""
    out: list = []
    for row in friedberg or ():
        one = next((p for p in out if _is_the_same(p, row)), None)
        if one is None:
            one = Publication()
            out.append(one)
        _put(one, row)
    out = _join_the_unnamed(out)
    alone: list = []
    for line in ktiv or ():
        line = _filled(line)
        if not line:
            continue
        words = _words(line)
        at = _PAGES_AT.search(line)
        pages = _page_marks(strip_marc_annotation_suffix(at.group(1))) if at else set(_NUMBER.findall(line))
        fits = [(fit, -number, one) for number, one in enumerate(out)
                if (fit := _fit(one, line, words, pages)) is not None]
        if fits:
            _put_line(max(fits, key=lambda found: found[:2])[2], line)
        elif not any(_key(line) == _key(one.article) for one in alone):
            alone.append(_of_a_line(line))
    for one in out:                             # now that all are put together by the years the list has
        _give_its_year(one)
        _in_its_language(one, hebrew)
    order = {kind: at for at, kind in enumerate(KINDS)}
    return sorted(out + alone, key=lambda one: (
        order.get(one.kind, len(KINDS)), (one.author(hebrew) or one.name(hebrew)).casefold(), one.year))


def citation(one: Publication, hebrew: bool, page_word: str) -> str:
    """One line to copy: the author, the names, the year and the pages. *page_word*: "p." in the
    reader's language."""
    author, title, article = one.author(hebrew), one.title(hebrew), one.article
    names = f"\u201c{article}\u201d, {title}" if article and title and _key(article) != _key(title) else (article or title)
    volume = f" {one.volume}" if one.volume and one.volume != one.year and _key(one.volume) not in _key(names) else ""
    year = f" ({one.year})" if one.year else ""
    pages = ", ".join(one.all_pages())
    return "".join((f"{author}, " if author else "", names, volume, year, f", {page_word} {pages}" if pages else ""))
