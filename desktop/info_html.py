# -*- coding: utf-8 -*-
"""What the info pane (``desktop/info_pane.py``) shows, as the HTML a QTextBrowser draws.

Four pages of one ``Info`` (``shared/manuscript_info.py``): in brief, the catalogues, the bibliography and the
measurements. A long list never pushes the rest away: in brief there is a line for each, the lists are closed
where they are long, and what is pressed opens in its place.

A right-to-left table is written with its cells turned round, the label last: Qt does not turn them.
"""
from __future__ import annotations

import html
import re
import zlib
from dataclasses import dataclass, field
from typing import Callable, Iterable, Optional

from genizah_core import tr
from shared.catalog_in_info import Placed
from shared.fragment_details import ktiv_url
from shared.manuscript_bibliography import DISCUSSION, INDEX, KINDS, KTIV, MENTIONED, TEXT, Publication, citation
from shared.manuscript_info import CONTENTS, Field, Info, Measured, Record, Source, Text, of_line

#: How many publications are shown in brief, and up to how many are shown there in full.
FIRST, IN_FULL = 5, 5
#: How many catalogues have a line in brief.
FIRST_SOURCES = 7
#: How many works of a codex are shown in brief before the rest is a press away.
FIRST_WORKS = 10
#: A long fact in brief: the lines it is cut to, as wide as the pane.
FACT_LINES = 2.3
#: A list longer than this starts with its mere mentions closed.
LONG_LIST = 12
#: Texts that are in brief already, or are read only in full.
NOT_IN_BRIEF = ("full", "references", "")
#: A text shorter than this is not sent to be translated; a date is.
LEAST_TO_TRANSLATE, LEAST_DATE = 10, 3

_HEBREW, _LATIN = re.compile(r"[\u0590-\u05ff\u0600-\u06ff]"), re.compile(r"[^\W\d_]")
_HEBREW_WORDS = re.compile(r"[\u0590-\u05ff\u0600-\u06ff]+(?:[ '\"\u05f3\u05f4-]+[\u0590-\u05ff\u0600-\u06ff]+)*")
_LRI, _RLI, _PDI = "\u2066", "\u2067", "\u2069"
CM, TIMES = "cm", "\u00d7"
#: The far cell of a heading: what is pressed there.
SHARE = 'width="35%"'


@dataclass(frozen=True)
class Tones:
    head: str
    quiet: str
    line: str
    link: str
    chip: str
    chip_text: str
    mark: str


LIGHT = Tones("#047857", "#6b7280", "#d1d5db", "#1d5fa8", "#d1fae5", "#065f46", "#c62828")
DARK = Tones("#7fd6b4", "#9aa4ac", "#3c4246", "#8ab8e6", "#2c4a41", "#c9f0df", "#ff7b7b")


def is_hebrew(text: str) -> bool:
    """Whether the text begins in Hebrew (or Arabic) letters: the way it is read, and its language."""
    letter = _LATIN.search(text or "")
    return bool(letter and _HEBREW.match(letter.group()))


def key_of(one: Text) -> str:
    return one.ask or f"t{zlib.crc32(one.text.encode('utf-8'))}"


@dataclass
class State:
    """What the reader opened, and the translations there are. *found*: where the words of the Catalog search
    that the manuscript was opened from stand; *turned*: the texts shown in translation for having them there."""
    translate: bool = False
    translated: dict = field(default_factory=dict)      # {ask: text}
    waiting: set = field(default_factory=set)
    original: set = field(default_factory=set)          # shown as they were written
    opened: set = field(default_factory=set)
    closed: set = field(default_factory=set)
    needle: str = ""
    found: Optional[Placed] = None
    turned: set = field(default_factory=set)


class Pages:
    """*cut*: a line's text shortened to a width in pixels, *measure*: the width of a text. *hebrew*: the
    program's language, *ink*: the text's own colour, for a name that is pressed. ``links``: what each link
    does, by its number."""

    def __init__(self, info: Info, state: State, tones: Tones, *, hebrew: bool, width: int, size: float,
                 cut: Callable[[str, float], str], measure: Callable[[str], float], page: tuple = (0, 0),
                 ink: str = "") -> None:
        self.info, self.state, self.tones, self.hebrew, self.width, self.size = info, state, tones, hebrew, width, size
        self._cut, self._measure, self.ink = cut, measure, ink or tones.link
        self.photos = info.of_page(*page)
        self.links: list = []

    # -- the parts ---------------------------------------------------------------------------

    def said(self, text: str, marks: Iterable[tuple] = ()) -> str:
        """The text in its own direction, whatever stands beside it; numbers alone in the page's. *marks*: the
        places of the words that were searched for."""
        def line_of(line: str, at: int) -> str:
            right = is_hebrew(line) if _LATIN.search(line) else self.hebrew
            before: dict = {}
            after: dict = {}
            if not right:           # a Hebrew word in it would turn round the numbers after it
                for words in _HEBREW_WORDS.finditer(line):
                    before[words.start()], after[words.end()] = _RLI, _PDI
            for start, end in marks:
                if at <= start < end <= at + len(line):
                    before[start - at] = before.get(start - at, "") + f'<b style="color:{self.tones.mark}">'
                    after[end - at] = "</b>" + after.get(end - at, "")
            places = sorted({0, len(line), *before, *after})
            shown = "".join(after.get(place, "") + before.get(place, "") + html.escape(line[place:until])
                            for place, until in zip(places, places[1:] + [len(line)]))
            return f"{_RLI if right else _LRI}{shown}{_PDI}" if line else ""
        out, at = [], 0
        for line in str(text).split("\n"):
            out.append(line_of(line, at))
            at += len(line) + 1
        return "<br>".join(out)

    def quiet(self, text: str) -> str:
        return f'<span style="color:{self.tones.quiet};font-size:{self.size - 1:.1f}pt">{text}</span>'

    def link(self, text: str, *does, colour: Optional[str] = None) -> str:
        self.links.append(does)
        return (f'<a href="l:{len(self.links) - 1}" style="color:{colour or self.tones.link};text-decoration:none">'
                f'{text}</a>')

    def tag(self, text: str) -> str:
        return (f'<span style="background-color:{self.tones.chip};color:{self.tones.chip_text};'
                f'font-size:{self.size - 1.5:.1f}pt">&nbsp;{html.escape(text)}&nbsp;</span>')

    def paragraph(self, inner: str, *, above: int = 0, below: int = 6, inside: int = 0) -> str:
        side = f"margin-{'right' if self.hebrew else 'left'}:{inside}px;" if inside else ""
        return f'<p dir="{"rtl" if self.hebrew else "ltr"}" style="margin-top:{above}px;margin-bottom:{below}px;{side}">{inner}</p>'

    def cells(self, first: str, second: str, *, of_first: str = "", of_second: str = "") -> str:
        """A row of two cells, *first* where reading begins."""
        near, far = ("right", "left") if self.hebrew else ("left", "right")
        way = "rtl" if self.hebrew else "ltr"
        a = f'<td align="{near}" valign="top" {of_first}><span dir="{way}">{first}</span></td>'
        b = f'<td align="{far if "width" in of_second else near}" valign="top" {of_second}><span dir="{way}">{second}</span></td>'
        return f"<tr>{b + a if self.hebrew else a + b}</tr>"

    def table(self, rows: Iterable[str], inside: int = 0) -> str:
        side = f' style="margin-{"right" if self.hebrew else "left"}:{inside}px"' if inside else ""
        return f'<table width="100%" cellpadding="2" cellspacing="0"{side}>{"".join(rows)}</table>'

    def pairs(self, rows: Iterable[tuple], inside: int = 0) -> str:
        """Labels and what stands against them, the labels as wide as the widest."""
        rows = [(label, value) for label, value in rows if value]
        if not rows:
            return ""
        wide = int(max(self._measure(label) for label, _value in rows)) + 16
        return self.table((self.cells(html.escape(label), value, of_first=f'width="{wide}" style="color:{self.tones.quiet}"')
                           for label, value in rows), inside)

    def head(self, title: str, count: str = "", end: str = "") -> str:
        said = html.escape(title) + (f' <span style="color:{self.tones.quiet};font-weight:normal">({html.escape(count)})</span>' if count else "")
        style = f'style="color:{self.tones.head};font-size:{self.size + 1:.1f}pt;font-weight:bold"'
        return (f'<table width="100%" cellpadding="0" cellspacing="0" style="margin-top:12px">'
                f'{self.cells(said, end or "&nbsp;", of_first=style, of_second=SHARE)}</table>'
                f'<hr style="background-color:{self.tones.line};height:1px;border:0">')

    def arrow(self, is_open: bool) -> str:
        return "\u25be" if is_open else ("\u25c2" if self.hebrew else "\u25b8")

    # -- texts and their translations ---------------------------------------------------------

    def _translated(self, one: Text) -> str:
        shown = self.state.translate or key_of(one) in self.state.turned
        return (one.stored or self.state.translated.get(one.ask, "")) if shown else ""

    def _marks(self, one: Text) -> tuple:
        """The places of the words that were searched for, in the text as it is shown."""
        found = self.state.found
        return found.marks.get(self.plain(one), ()) if found is not None and not one.word else ()

    def plain(self, one: Text) -> str:
        """The text to show, without a link to its other one."""
        text = tr(one.text) if one.word else one.text
        other = self._translated(one)
        return other if other and key_of(one) not in self.state.original else text

    def text(self, one: Text) -> str:
        shown = self.said(self.plain(one), self._marks(one))
        if one.href:
            kind, _colon, value = one.href.partition(":")
            shown = self.link(shown, "http", ktiv_url(value) if kind == "ktiv" else value) if kind in ("ktiv", "web") else self.link(shown, kind, value)
        return self._with_the_rest(one, shown)

    def _with_the_rest(self, one: Text, shown: str) -> str:
        """The text as it is shown, with the way to its other language and its note."""
        if self._translated(one):
            was = key_of(one) in self.state.original
            shown += " " + self.quiet(self.link(tr("Translated") if was else tr("Original"), "swap", key_of(one)))
        elif one.ask in self.state.waiting:
            shown += " " + self.quiet(html.escape(tr("Translating...")))
        elif self.state.translate and to_translate(one, self.hebrew):
            shown += " " + self.quiet(self.link(html.escape(tr("Translate")), "translate", one))
        if not one.note:
            return shown
        shown += f" {self.quiet(html.escape(tr(one.note)))}"
        # A Hebrew name and its Hebrew note are read as one, also where the name takes two lines of an English pane.
        return f"\u2067{shown}\u2069" if is_hebrew(one.text) and is_hebrew(tr(one.note)) else shown

    def field(self, one: Field) -> str:
        return ("<br>" if one.between == "\n" else one.between).join(self.text(text) for text in one.texts)

    # -- in brief ------------------------------------------------------------------------------

    def _size(self) -> str:
        """The leaf on screen where one was measured on it, else the largest; then the catalogue's."""
        measured, said = [one for one in self.info.measured if one.width], []
        here = [one for one in self.photos if one.width]
        if len(here) == 1:
            said.append(f"{lengths(here[0].width, here[0].height)} {self.quiet(tr('by the photograph'))}")
        elif measured:
            largest = lengths(max(one.width for one in measured), max(one.height for one in measured))
            alone = len(measured) == 1
            said.append((largest if alone else tr("up to {size}").format(size=largest)) + " "
                        + self.quiet(tr("by the photograph") if alone else tr("by the photographs")))
        size = next((size for size in self.info.sizes if size[0]), None)
        if size:
            said.append(f"{lengths(*size[:2])} {self.quiet(tr('by the catalogue'))}")
        return " \u00b7 ".join(said)

    def _lines(self) -> str:
        lines = [one.lines for one in (self.photos or self.info.measured) if one.lines]
        if not lines:
            return ""
        return str(lines[0]) if min(lines) == max(lines) else f"{min(lines)}\u2013{max(lines)}"

    def brief(self) -> str:
        info = self.info
        out = self.pairs([(tr(one.label), self._fact(one)) for one in info.facts]
                         + [(tr("Size"), self._size()), (tr("Lines"), self._lines())])
        out += self._contents()
        named = [source for source in info.sources if source.key not in NOT_IN_BRIEF and source.first()]
        if info.sources:
            out += self.head(tr("Catalogues"), self._records(info.records), self.link(tr("All"), "tab", "catalogues"))
            for source in named[:FIRST_SOURCES]:
                out += self.paragraph(self._source_name(source) + "<br>" + self.said(self.short(source.first(), 1.9)), below=5)
            if len(info.sources) > len(named[:FIRST_SOURCES]):
                rest = [source for source in info.sources if source not in named[:FIRST_SOURCES]]
                names = ", ".join(tr(source.name) for source in rest)
                out += self.paragraph(self.quiet(self.link(html.escape(tr("Also: {names}").format(names=names)), "tab", "catalogues")))
        found = info.publications
        if found:
            out += self.head(tr("Bibliography"), str(len(found)), self.link(tr("All"), "tab", "bibliography"))
            if len(found) <= IN_FULL:
                out += "".join(self.publication_in_full(one) for one in found)
            else:
                out += self.paragraph(self.quiet(" \u00b7 ".join(self._kinds())), below=4)
                out += self.table(self._row(at) for at in range(FIRST))
                out += self.paragraph(self.link(html.escape(tr("All {n} publications").format(n=len(found))), "tab", "bibliography"), above=4)
        return out

    def _contents(self) -> str:
        """The works of a codex, each on a line of its own."""
        works, is_open = self.info.contents, "contents" in self.state.opened
        if not works:
            return ""
        out = self.head(tr(CONTENTS), str(len(works)))
        out += "".join(self._work(one) for one in (works if is_open else works[:FIRST_WORKS]))
        if len(works) > FIRST_WORKS:
            out += self.paragraph(self.link(html.escape(tr("Show less") if is_open else tr("Show more")), "open", "contents", is_open))
        return out

    def _work(self, one: Text) -> str:
        """A work's line: pressed, it opens what Ktiv says of the work, whose page there is a link beside it."""
        fields = of_line(one, self.info)
        if not fields:
            return self.paragraph(self.text(one), below=4)
        is_open = one.href in self.state.opened
        name = self.link(self.said(self.plain(one), self._marks(one)), "open", one.href, is_open, colour=self.ink)
        said = self.link(self.arrow(is_open), "open", one.href, is_open) + " " + self._with_the_rest(one, name)
        out = self.paragraph(f"{said} {self.quiet(self.link(html.escape(tr('Ktiv')), 'http', ktiv_url(one.href.removeprefix('ktiv:'))))}", below=4)
        return out + (self.pairs([(tr(field.label), self.field(field)) for field in fields], inside=14) + self.paragraph("", below=2) if is_open else "")

    def _fact(self, one: Field) -> str:
        """A fact in some three lines, the rest a press away: a title can hold all that a manuscript has."""
        key = f"fact:{one.label}"
        if len(one.texts) != 1 or one.texts[0].href or self._translated(one.texts[0]) or self._marks(one.texts[0]):
            return self.field(one)
        short = self.short(one.texts[0], FACT_LINES)
        if short == " ".join(self.plain(one.texts[0]).split()):
            return self.field(one)
        if key in self.state.opened:
            return f"{self.field(one)} {self.link(html.escape(tr('Show less')), 'open', key, True)}"
        return f"{self.said(short)} {self.link(html.escape(tr('Show more')), 'open', key, False)}"

    @staticmethod
    def _records(count: int) -> str:
        return tr("1 record") if count == 1 else tr("{n} records").format(n=count)

    def _kinds(self) -> list:
        said = {TEXT: tr("{n} with a transcription"), DISCUSSION: tr("{n} discussion"), INDEX: tr("{n} index"),
                MENTIONED: tr("{n} mention")}
        counts = {kind: sum(one.kind == kind for one in self.info.publications) for kind in KINDS}
        return [said[kind].format(n=n) for kind, n in counts.items() if n]

    def short(self, one: Text, lines: float) -> str:
        text = " ".join(self.plain(one).split())
        return self._cut(text, self.width * lines - 24)

    # -- the catalogues --------------------------------------------------------------------------

    def _source_name(self, source: Source, found: int = 0) -> str:
        count = found or len(source.records)
        many = f" {self.quiet(f'({count})')}" if len(source.records) > 1 else ""
        return f"<b>{self.said(tr(source.name))}</b>{many}"

    def sources(self) -> list:
        """The catalogues with what was asked for in them: [(source, its records)]."""
        needle = self.state.needle.casefold().split()
        out = []
        for source in self.info.sources:
            name = tr(source.name).casefold()
            found = [one for one in source.records if all(word in name or word in one.words() for word in needle)]
            if found:
                out.append((source, found))
        return out

    def catalogues(self) -> str:
        shown, needle = self.sources(), bool(self.state.needle.strip())
        found = self.state.found.sources if self.state.found is not None else ()
        out = ""
        if len(self.info.detail.get("records") or ()) > 1 and not needle:
            out += self.paragraph(self.link(html.escape(tr("Compare in a table")), "compare"), above=2, below=2)
        if not shown:
            return out + self.nothing()
        for source, records in shown:
            key = f"source:{source.name}"
            is_open = needle or key in self.state.opened or (
                (len(shown) == 1 or source.name in found) and key not in self.state.closed)
            name = self.link(self.arrow(is_open), "open", key, is_open) + " " + self.link(
                self._source_name(source, len(records)), "open", key, is_open, colour=self.ink)
            if not is_open:
                first = source.first()
                line = self.said(self.short(first, 1)) if first else self.said(self._cut(
                    "; ".join(f"{tr(one.label)}: {one.between.join(map(self.plain, one.texts))}" for one in records[0].fields), self.width - 24))
                out += self.paragraph(f"{name}<br>{line}", above=8, below=3)
                continue
            out += self.paragraph(name, above=8, below=3)
            for record in records:
                out += self.record(record)
            if source.href:
                out += self.paragraph(self.link(html.escape(tr("View on PGP")), "http", source.href), inside=14)
        return out

    def record(self, record: Record) -> str:
        out = self.paragraph(self.text(record.line), above=8 if record.work else 0, below=3, inside=14) if record.line else ""
        return out + (self.pairs([(tr(one.label), self.field(one)) for one in record.fields], inside=14)
                      + self.paragraph("", below=2) if record.fields else "")

    # -- the bibliography ------------------------------------------------------------------------

    def found(self) -> list:
        """The publications asked for, by their places in the list."""
        needle = self.state.needle.casefold().split()
        return [at for at, one in enumerate(self.info.publications)
                if all(word in one.searched() for word in needle)]

    def bibliography(self) -> str:
        shown, needle = self.found(), bool(self.state.needle.strip())
        if not shown:
            return self.nothing()
        names = {TEXT: tr("With a transcription"), DISCUSSION: tr("Discussion"), INDEX: tr("Index"), MENTIONED: tr("Mentioned")}
        out = ""
        for kind in KINDS:
            of_kind = [at for at in shown if self.info.publications[at].kind == kind]
            if not of_kind:
                continue
            key = f"kind:{kind}"
            closed = kind == MENTIONED and len(shown) > LONG_LIST and len(of_kind) < len(shown)
            is_open = needle or key in self.state.opened or not (closed or key in self.state.closed)
            head = (self.link(self.arrow(is_open), "open", key, is_open) + " " + self.link(
                f"<b>{html.escape(names[kind])}</b> {self.quiet(f'({len(of_kind)})')}", "open", key, is_open, colour=self.ink))
            out += self.paragraph(head, above=9, below=3)
            if is_open:
                out += "".join(self._entry(at) for at in of_kind)
        return out

    def _entry(self, at: int) -> str:
        is_open = f"publication:{at}" in self.state.opened
        return self.table([self._row(at)]) + (self.publication_in_full(self.info.publications[at], inside=14) if is_open else "")

    def _row(self, at: int) -> str:
        """A publication in one line: the author, its name, the year, and the pages at the line's end."""
        one, key = self.info.publications[at], f"publication:{at}"
        pages = one.all_pages()
        for_pages = min(110, self.width // 4)
        end = self._cut(f"{tr('p.')} {', '.join(pages)}", for_pages - 6) if pages else ""
        author = one.author(self.hebrew)
        author = author.split(",")[0].split(";")[0].split("&")[0].strip() + (", " if author else "")
        volume = f" {one.volume}" if one.volume and not one.article and (one.numbered or not one.year) else ""
        year = volume + (f" ({one.year})" if one.year else "")
        room = self.width - for_pages - self._measure(author) * 1.15 - self._measure(year) - 34
        name = self._cut(" ".join(one.name(self.hebrew).split()), max(80, room))
        said = f"{f'<b>{self.said(author.rstrip(chr(32)+chr(44)))}</b>, ' if author else ''}{self.said(name)}{html.escape(year)}"
        is_open = key in self.state.opened
        return self.cells(self.link(said, "open", key, is_open, colour=self.ink), self.quiet(self.said(end)) if end else "",
                          of_second=f'width="{for_pages}"')

    def publication_in_full(self, one: Publication, inside: int = 0) -> str:
        author, title = one.author(self.hebrew), one.title(self.hebrew)
        article = one.article
        quotes = "\u201e\u201d" if is_hebrew(article) else "\u201c\u201d"
        name = self.said(quotes[0] + article + quotes[1]) if article and title else self.said(article or title)
        name += f", {self.said(title)}" if article and title else ""
        name += f" {self.said(one.volume)}" if one.volume and one.volume != one.year else ""
        year = f" ({html.escape(one.year)})" if one.year else ""
        has = (f" {self.tag(tr('Has Transcription'))}" if one.transcription else "") + (f" {self.tag(tr('Has Translation'))}" if one.translation else "")
        first = f"{f'<b>{self.said(author)}</b>, ' if author else ''}{name}{year}{has}"
        pages = "; ".join(f"{html.escape(tr(kind))}: {tr('p.')} {self.said(', '.join(found))}" if found else html.escape(tr(kind))
                          for kind, found in one.pages.items())
        lists = " + ".join(tr("Ktiv") if name_ == KTIV else tr("Friedberg") for name_ in one.lists)
        lines = [first, f"{pages} \u00b7 {self.quiet(html.escape(lists))}" if pages else self.quiet(html.escape(lists))]
        lines += [self.quiet(f"{html.escape(tr('Also as'))}: {self.said(other)}") for other in one.names]
        lines += [self.said(note) for note in one.notes]
        lines += [self.link(html.escape(_site(address)), "http", address) for address in one.addresses[:3]]
        return self.paragraph("<br>".join(lines), below=8, inside=inside)

    # -- the measurements --------------------------------------------------------------------------

    def measurements(self) -> str:
        info, out = self.info, ""
        if self.photos:
            out += self.head(tr("This image"))
            for one in self.photos:
                if len(self.photos) > 1:            # an opening: two pages in one photograph
                    out += self.paragraph(f"<b>{self.said(self._photo(one))}</b>", above=4, below=2)
                margins = ", ".join(f"{name} {cm:.1f}" for name, cm in zip(
                    (tr("above"), tr("below"), tr("right"), tr("left")), one.margins))
                out += self.pairs((
                    (tr("Page Size"), lengths(one.width, one.height)),
                    (tr("Written Area"), lengths(one.written_width, one.written_height)),
                    (tr("Margins"), f"{margins} {tr(CM)}" if margins else ""),
                    (tr("Lines"), str(one.lines or "")),
                    (tr("Line spacing"), f"{one.spacing:.1f} {tr('mm')}" if one.spacing else ""),
                    (tr("Letter height"), f"{one.letters:.1f} {tr('mm')}" if one.letters else ""),
                    (tr("Text Density"), f"{one.density:.1f} {html.escape(tr('per 10cm'))}" if one.density else ""))) + self.paragraph("", below=2)
        if info.sizes or info.size_category:
            out += self.head(tr("By the catalogues"))
            for width, height, inner_width, inner_height in info.sizes:
                out += self.pairs(((tr("Page Size"), lengths(width, height)),
                                   (tr("Written Area"), lengths(inner_width, inner_height))))
            out += self.pairs([(tr("Size Category"), html.escape(tr(info.size_category)))])
        others = [one for one in info.measured if one not in self.photos]
        if others:
            is_open = "images" in self.state.opened or not self.photos
            head = self.link(html.escape(tr("Hide")) if is_open else html.escape(tr("Show")), "open", "images", is_open)
            out += self.head(tr("All images"), str(len(info.measured)), head if self.photos else "")
            if is_open:
                out += self._all_images()
        return out or self.nothing()

    @staticmethod
    def _photo(one: Measured) -> str:
        leaf = {"Left": tr("left leaf"), "Right": tr("right leaf")}.get(one.leaf, "")
        return ", ".join(filter(None, (one.label or one.side or one.fgp, leaf)))

    def _all_images(self) -> str:
        columns = (tr("Image"), tr("Page Size"), tr("Written Area"), tr("Lines"), tr("Line spacing"),
                   tr("Letter height"), tr("Text Density"))
        near = "right" if self.hebrew else "left"

        def row(cells: Iterable[str], style: str = "") -> str:
            made = [f'<td align="{near}" {style}>{cell}</td>' for cell in cells]
            return f"<tr>{''.join(reversed(made) if self.hebrew else made)}</tr>"
        rows = [row(map(html.escape, columns), f'style="color:{self.tones.quiet}"')]
        for one in self.info.measured:
            rows.append(row((self.said(self._photo(one)), lengths(one.width, one.height, unit=False),
                             lengths(one.written_width, one.written_height, unit=False), str(one.lines or ""),
                             *(f"{number:.1f}" if number else "" for number in (one.spacing, one.letters, one.density)))))
        return self.table(rows) + self.paragraph(self.quiet(html.escape(tr("Sizes in cm, width by height; line spacing and letter height in mm; text density per 10 cm."))), above=6)

    def nothing(self) -> str:
        return self.paragraph(self.quiet(html.escape(tr("Nothing found") if self.state.needle.strip()
                                                     else tr("Nothing is recorded here."))), above=8)

    # -- to copy ------------------------------------------------------------------------------------

    def copied(self, tab: str) -> str:
        """The page's list as lines of text: what was asked for, all of it, open or closed."""
        if tab == "bibliography":
            return "\n".join(citation(self.info.publications[at], self.hebrew, tr("p.")) for at in self.found())
        out = []
        for source, records in self.sources():
            out.append(tr(source.name))
            for record in records:
                if record.line:
                    out.append(self.plain(record.line))
                for one in record.fields:
                    texts = [self.plain(text) for text in one.texts]
                    if one.label == CONTENTS:             # with the leaves, and each work on a line of its own
                        texts = ["", *(f"{said} ({text.note})" if text.note else said for said, text in zip(texts, one.texts))]
                    out.append(f"{tr(one.label)}: {one.between.join(texts)}")
            out.append("")
        return "\n".join(out).strip()


def _site(address: str) -> str:
    """The name of the site, for a link: an address is too long to read."""
    return tr("Read at {site}").format(site=address.split("/")[2].removeprefix("www."))


def lengths(width: float, height: float, unit: bool = True) -> str:
    return f"{width:.1f} {TIMES} {height:.1f}{' ' + html.escape(tr(CM)) if unit else ''}" if width and height else ""


def is_date(one: Text) -> bool:
    """Whether it is a date in Ktiv's record, or in that of a codex's work."""
    return one.ask == "date" or "_date_" in one.ask


def to_translate(one: Text, hebrew: bool) -> bool:
    """Whether the text is to be sent for a translation: it is long enough, and in the other language."""
    least = LEAST_DATE if is_date(one) else LEAST_TO_TRANSLATE
    return bool(one.ask) and not one.stored and len(one.text) >= least and bool(_LATIN.search(one.text)) \
        and is_hebrew(one.text) != hebrew


def asked_for(info: Info, hebrew: bool) -> list:
    """Every text of the manuscript that can be translated, once; not those of a codex's works, which may be very
    many: each has its own Translate."""
    texts = [text for one in info.facts for text in one.texts]
    for source in info.sources:
        for record in source.records:
            if record.work:
                continue
            texts += [record.line] if record.line else []
            texts += [text for one in record.fields for text in one.texts]
    return list({one.ask: one for one in texts if to_translate(one, hebrew)}.values())
