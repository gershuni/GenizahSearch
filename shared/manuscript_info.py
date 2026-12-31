# -*- coding: utf-8 -*-
"""Everything known about a manuscript besides its text, gathered for one place on screen.

It lies in many lists: the Friedberg catalogues' records, their free descriptions and measurements, Ktiv's
record, Princeton's, Cambridge's or Oxford's, and two bibliographies. ``gather`` reads them and gives them as
``Info``: a few facts, the catalogues by source, the publications (``shared/manuscript_bibliography.py``) and
the measurements of each photograph. What the lists say is given as they say it, each with where it is from;
only repetitions go.

Labels are English keys, for the reader's language to be put on them by whoever shows them. No user interface,
no network. ``gather`` reads the sidecars: call it off the thread that draws.
"""
from __future__ import annotations

import logging
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Optional

from shared import codex_contents
from shared.manuscript_bibliography import publications

logger = logging.getLogger(__name__)

_SPACES = re.compile(r"[^\S\n]+")
_LINES = re.compile(r"\s*\n\s*")
_FRAME = re.compile(r"\[\$?([^$\]]+)\$?\]\s*:?\s*")
_TEXT_WORD = re.compile(r"\s*\[(?:טקסט|Text)\]\s*$")
#: Sources that say who holds the manuscript or where the record was made, not what a catalogue says of it.
_FIELDS = (("GenizahLanguages", "Language"), ("TypeOfScript", "Script Type"), ("TypeOfScriptStyle", "Script Style"),
           ("TypeOfScriptPlace", "Script Place"), ("TypeOfVocalization", "Vocalization"),
           ("FragmentMaterial", "Material"), ("FragmentStatus", "Condition"))
#: The label of a codex's works.
CONTENTS = "Table of contents"
#: The languages of a work's record in Ktiv, by their codes there: (English, Hebrew).
_LANGUAGES = {"heb": ("Hebrew", "עברית"), "ara": ("Arabic", "ערבית"), "jrb": ("Judeo-Arabic", "ערבית-יהודית"), "arc": ("Aramaic", "ארמית"),
              "per": ("Persian", "פרסית"), "jpr": ("Judeo-Persian", "פרסית-יהודית"), "lad": ("Ladino", "לאדינו"), "yid": ("Yiddish", "יידיש"),
              "gre": ("Greek", "יוונית"), "grc": ("Greek", "יוונית"), "lat": ("Latin", "לטינית"), "spa": ("Spanish", "ספרדית"),
              "tur": ("Turkish", "טורקית"), "syr": ("Syriac", "סורית"), "cop": ("Coptic", "קופטית")}
_MENTIONS = ("Personalities", "Places", "Creations", "Dates", "Groups")


@dataclass(frozen=True)
class Text:
    """A piece of text. *stored*: its translation into the reader's language, where there is one; *ask*: the
    key to ask for one by. *href*: where it leads ("tag:letter", "domain:Piyyut", "author:..", "ktiv:9900..", the
    page of a record in Ktiv, or "web:https://.."). *note*: where it is from, or which leaves it is on, shown quietly after it: an
    English key too. *word*: the text itself is such a key."""
    text: str
    stored: str = ""
    ask: str = ""
    href: str = ""
    note: str = ""
    word: bool = False


@dataclass(frozen=True)
class Field:
    label: str
    texts: tuple
    between: str = ", "

    def words(self) -> str:
        return " ".join(part for one in self.texts for part in (one.text, one.stored))


@dataclass
class Record:
    """One record of a catalogue: what the fragment is, in a line, and the rest of what it says. *work*: the number of
    the record in Ktiv, where it is of one of the codex's works."""
    line: Optional[Text] = None
    fields: list = field(default_factory=list)
    work: str = ""

    def words(self) -> str:
        said = [self.line.text, self.line.stored] if self.line else []
        return " ".join(said + [one.words() for one in self.fields]).casefold()


@dataclass
class Source:
    """A catalogue, and its records. *href*: the record on its own site."""
    key: str
    name: str
    records: list = field(default_factory=list)
    href: str = ""

    def first(self) -> Optional[Text]:
        return next((record.line for record in self.records if record.line and not record.work), None)


@dataclass
class Measured:
    """What was measured on one photograph of a page; lengths in centimetres, the spacing and the letters' height in
    millimetres; the density is FGP's number, to ten centimetres."""
    fgp: str
    side: str
    label: str = ""
    width: float = 0.0
    height: float = 0.0
    written_width: float = 0.0
    written_height: float = 0.0
    margins: tuple = ()              # above, below, right, left
    lines: int = 0
    spacing: float = 0.0
    letters: float = 0.0
    density: float = 0.0
    leaf: str = ""                   # "Left" or "Right", where one photograph has two leaves


@dataclass
class Info:
    sys_id: str
    facts: list = field(default_factory=list)
    sources: list = field(default_factory=list)
    publications: list = field(default_factory=list)
    measured: list = field(default_factory=list)
    sizes: list = field(default_factory=list)          # by the catalogues: (width, height, written w, written h)
    size_category: str = ""
    images: list = field(default_factory=list)
    detail: dict = field(default_factory=dict)         # FjmsService.get_catalog_detail, for the comparison
    contents: tuple = ()                               # the works of a codex, as Ktiv lists them: in its record too
    ask_contents: bool = False                         # the library may know more of them (codex_contents.ask)
    works: dict = field(default_factory=dict)          # the works' own records in Ktiv: {number: Record}

    @property
    def records(self) -> int:
        return sum(len(source.records) for source in self.sources)

    def of_page(self, page: int, pages: int = 0) -> list:
        """What was measured on the photograph shown as page *page* of *pages*."""
        from shared.fgp_service import fgp_image_number_for_displayed_page
        number = fgp_image_number_for_displayed_page(self.images, page, pages) if self.images and page else ""
        return [one for one in self.measured if number and one.fgp == f"C{number}"]

    def empty(self) -> bool:
        return not (self.facts or self.sources or self.publications or self.measured or self.sizes)


def tidy(value: Any) -> str:
    """The text without the marks and the line ends of the database it came from."""
    if value is None:
        return ""
    text = str(value).replace("\r\n", "\n").replace("\r", "\n").replace("@", "")
    text = _LINES.sub("\n", _SPACES.sub(" ", text)).strip(" \n;")
    return "" if text in ("None", "0", "0.0") else text


def _number(value: Any) -> str:
    text = tidy(value)
    return text[:-2] if text.endswith(".0") else text


def _float(value: Any) -> float:
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return 0.0


def _once(texts: Iterable) -> tuple:
    seen, out = set(), []
    for one in texts:
        if one and one.text and one.text not in seen:
            seen.add(one.text)
            out.append(one)
    return tuple(out)


def _field(label: str, texts: Iterable, between: str = ", ") -> list:
    found = _once(texts)
    return [Field(label, found, between)] if found else []


def frame_text(frame: str) -> str:
    """"[$Piyyut$] (Yotzer): .." as a reader writes it: "Piyyut (Yotzer): ..".
    A name with nothing after it stays as a name."""
    text = _FRAME.sub(lambda m: f"{m.group(1).strip()}: ", tidy(frame), count=1)
    return re.sub(r":\s*(\([^)]*\)):?", r" \1:", text, count=1).strip(" :")


def source_name(name: str, name_heb: str, hebrew: bool) -> str:
    from shared.fjms_service import get_catalog_source_he, get_team_header_name, is_team_source
    if is_team_source(name):
        return get_team_header_name(name, is_heb=hebrew)
    if not hebrew:
        return name
    known = get_catalog_source_he(name)
    return known if known != name else (tidy(name_heb) or name)


class _Stored:
    """The translations the database holds, into the reader's language only, by the text they are of."""

    def __init__(self, sys_id: str, hebrew: bool, part: Optional[Mapping] = None):
        direction = "en2he" if hebrew else "he2en"
        self._by_text, self.princeton, self._oxford = {}, {}, {}
        try:
            from shared.translation_service import TranslationService
            service = TranslationService(thread_safe=True)
        except Exception as e:
            logger.debug("No stored translations: %s", e)
            return
        try:
            if hebrew and service.pgp_available():
                self.princeton = service.get_pgp_translations_by_sys_ids([sys_id]).get(sys_id) or {}
            said = [text for key in ("title", "contents") if (text := str((part or {}).get(key) or "").strip())]
            if hebrew and said and service.oxford_available():
                self._oxford = service.get_oxford_translations_batch(said)
            if service.fjms_available():
                for name in ("RunningTitle", "FreeDesc", "FullText", "TextualFrame", "Title"):
                    self._by_text.update(service.get_fjms_translations_by_text(name, [sys_id], direction).get(sys_id, {}))
        except Exception as e:
            logger.debug("Stored translations of %s could not be read: %s", sys_id, e)
        finally:
            service.close()

    def of(self, text: Any) -> str:
        found = self._by_text.get(str(text or "").strip())
        if not found:
            return ""
        translated = tidy(found[0])
        return translated if translated != tidy(text) else ""

    def of_oxford(self, text: Any) -> str:
        return tidy(self._oxford.get(str(text or "").strip()))


def _letters(text: str) -> str:
    return re.sub(r"\W+", "", text).lower()


def _sources(detail: Mapping, stored: _Stored, hebrew: bool) -> list:
    """The Friedberg catalogues: a source once, however many records it has."""
    from shared.fjms_service import GENERIC_SOURCE_NAMES, split_textual_frames
    one, other = ("heb", "eng") if hebrew else ("eng", "heb")
    out: dict = {}

    def source(name: str, name_heb: str) -> Source:
        shown = source_name(name, name_heb, hebrew)
        return out.setdefault(shown, Source(name, shown))

    for record in detail.get("records") or ():
        name = tidy(record.get("source_name"))
        if not name or name in GENERIC_SOURCE_NAMES:
            continue
        rec_id = record.get("unit_catalog_rec_id")
        running = [Text(tidy(row.get("running_title")), stored.of(row.get("running_title")))
                   for row in (detail.get("running_titles") or {}).get(rec_id, ())]
        whole = record.get(f"textual_frame_{one}") or record.get(f"textual_frame_{other}") or ""
        detailed = [Text(frame_text(row.get(one) or row.get(other)), frame_text(stored.of(row.get("heb"))))
                    for row in (detail.get("textual_frames") or {}).get(rec_id, ())]
        # A translation is kept by the passage, and a passage the content says too is not shown again: its
        # translation goes to the content. The passage may lack the genre that the content opens with.
        kept = {_letters(text.text): text.stored for text in detailed if text.stored}
        frames = [Text(frame_text(frame), kept.get(_letters(frame)) or kept.get(_letters(_FRAME.sub("", frame, count=1)), ""))
                  for frame in split_textual_frames(whole) or [whole]]
        if not any(frame.text for frame in frames):
            frames, detailed = detailed, []
        titles = [Text(_TEXT_WORD.sub("", tidy(record.get(first) or record.get(second))), stored.of(record.get(second)))
                  for first, second in ((("genizah_title_org", "genizah_title_eng"), ("title_heb", "title")) if hebrew else
                                        (("genizah_title_eng", "genizah_title_org"), ("title", "title_heb")))]
        running, frames, titles = _once(running), _once(frames), _once(titles)
        if len(frames) > 1:
            told = any(frame.stored for frame in frames)        # what has no translation stays as it is
            frames = (Text("; ".join(f.text for f in frames), "; ".join(f.stored or f.text for f in frames) if told else ""),)
        head = (running or frames or titles or (None,))[0]
        rest = Record(head)
        rest.fields += _field("Running Title", running[1:], "; ") if running else []
        rest.fields += _field("Content", [frame for frame in frames if frame is not head], "; ")
        said_so = _letters(" ".join(text.text for text in (head, *frames) if text))
        # The same passages one by one, often with the author's name and the leaf each is on.
        rest.fields += _field("Detailed Content", [text for text in detailed if _letters(text.text) not in said_so], "; ")
        rest.fields += _field("Title", [title for title in titles
                                        if title is not head and _letters(title.text) not in said_so])
        rest.fields += _field("Notes", [Text(tidy(row.get("comment")))
                                          for row in (detail.get("running_titles") or {}).get(rec_id, ())], "; ")
        author = tidy(record.get("author_text"))
        rest.fields += _field("Author", [Text(author, href=f"author:{author}")]) if author else []
        rest.fields += _field("Date", [Text(tidy(record.get("copy_date")))])
        rest.fields += _field("Place", [Text(tidy(record.get("copy_place")))])
        mentions = (detail.get("mentions") or {}).get(rec_id, ())
        kinds = [*_MENTIONS, *sorted({tidy(row.get("mention_type")) for row in mentions} - {*_MENTIONS, ""})]
        for kind in kinds:
            rest.fields += _field(kind, [Text(tidy(row.get("mention"))) for row in mentions if row.get("mention_type") == kind])
        said = (detail.get("fields") or {}).get(rec_id) or {}
        for category, label in _FIELDS:
            rest.fields += _field(label, _values(said.get(category), hebrew))
        for name_, label in (("num_folio", "Folios"), ("num_bifolio", "Bifolios"), ("num_row", "Lines"), ("num_column", "Columns")):
            rest.fields += _field(label, [Text(_number(record.get(name_)))])
        if rest.line or rest.fields:
            source(name, record.get("source_name_heb")).records.append(rest)
    described: dict = {}
    for row in detail.get("free_descriptions") or ():
        name, text = tidy(row.get("source_name")), tidy(row.get("text"))
        if not text:
            continue
        known = bool(name) and name not in GENERIC_SOURCE_NAMES
        found = source(name, row.get("source_name_heb")) if known else out.setdefault("", Source("", "Other descriptions"))
        described.setdefault(id(found), (found, []))[1].append(
            Text(text, stored.of(row.get("text"))))
    for found, texts in described.values():
        if len(found.records) == 1 and found.records[0].line:      # the one record it can be about
            found.records[0].fields += _field("Description", texts, "\n")
        else:
            found.records += [Record(text) for text in _once(texts)]
    whole = [Record(Text(tidy(row.get("text")), stored.of(row.get("text"))))
             for row in detail.get("full_texts") or () if tidy(row.get("text"))]
    # A catalogue's own order, the shorter ones first: a list of dozens does not hide the rest.
    ordered = sorted((one for key, one in out.items() if key), key=lambda source: len(source.records))
    return ordered + ([out[""]] if "" in out else []) + ([Source("full", "Scholarly Description", whole)] if whole else [])


def _values(rows: Optional[Iterable], hebrew: bool) -> list:
    return [Text(tidy((row.get("value_heb") if hebrew else row.get("value")) or row.get("value") or row.get("value_heb")))
            for row in rows or ()]


def _asked(meta_key: str, value: Any) -> Text:
    return Text(tidy(value), ask=meta_key)


def _kept(storage: Optional[Mapping]) -> str:
    """Where the library keeps it: "Taylor-Schechter, Box 5, Fol. 3"."""
    storage = storage or {}
    parts = [("", "collection_name"), ("Box ", "ob_box"), ("Vol. ", "ob_volume"), ("Fol. ", "ob_folio")]
    return ", ".join(word + tidy(storage.get(key)) for word, key in parts if tidy(storage.get(key)))


def _contents(contents: codex_contents.Contents) -> tuple:
    """The works, each with its leaves and, where it has a record of its own, the way to it."""
    return tuple(Text(line.name or line.pages, ask=f"contents_{at}", href=f"ktiv:{number}" if number else "",
                      note=line.pages.replace(" ", "\u00a0", 1) if line.name else "")     # "עמ' 1-10" stays on one line
                 for at, (line, number) in enumerate(codex_contents.listed(contents)))


def _of_work(work: Mapping, hebrew: bool) -> Record:
    """All that Ktiv says of one work of the codex."""
    number = work["sys_id"]

    def said(label: str, key: str, between: str = "; ", end: str = "") -> list:
        return _field(label, [Text(tidy(one).rstrip(end), ask=f"{number}_{key}_{at}") for at, one in enumerate(work.get(key) or ())], between)
    fields = _field("Author", [Text(tidy(work.get("author")).strip(" ,"))]) + said("Date", "date", end=".")
    fields += _field("Language", [Text(_LANGUAGES.get(code, (code, code))[hebrew]) for code in work.get("languages") or ()])
    fields += said("Script", "script") + said("People", "people") + said("Subjects", "subjects", end=".") + said("Also as", "also")
    fields += said("Notes", "notes", "\n") + said("Colophon", "colophon", "\n") + said("Bibliography", "bibliography", "\n")
    fields += _field("Links", [Text(name or address, href=f"web:{address}", note=address.split("/")[2].removeprefix("www."))
                               for name, address in work.get("links") or ()], "\n")
    fields += said("Collection & Storage", "owner", end=".")
    title, leaves = tidy(work.get("title")), tidy(work.get("pages")).strip(" .")
    return Record(Text(title or leaves, ask=f"{number}_title", href=f"ktiv:{number}", note=leaves.replace(" ", "\u00a0", 1) if title else ""),
                  fields, number)


def _works(contents: codex_contents.Contents, listed: tuple, hebrew: bool) -> dict:
    """The works' records by their numbers, in the order of the table; one that is on no line of it is after them."""
    order = {one.href.removeprefix("ktiv:"): at for at, one in enumerate(listed) if one.href}
    works = sorted(contents.works, key=lambda one: order.get(one["sys_id"], len(order) + len(listed)))
    return {one["sys_id"]: _of_work(one, hebrew) for one in works}


def of_line(line: Text, info: Info) -> list:
    """What is known of the work on a line of the table: its own name in Ktiv, where the line has another, and the
    fields of its record."""
    record = info.works.get(line.href.removeprefix("ktiv:")) if line.href else None
    if record is None:
        return []
    named = record.line is None or _letters(record.line.text) in _letters(line.text)
    return ([] if named else [Field("Title", (record.line,))]) + record.fields


def _ktiv(marc: Mapping, title: str, physical: str, storage: Optional[Mapping], hebrew: bool, contents: tuple = (),
          works: Iterable[Record] = ()) -> list:
    given, english = Text(tidy(title)), _asked("eng_title", marc.get("english_title"))
    line, other = ((given, english) if hebrew and given.text or not english.text else (english, Text("")))
    fields = _field("English Title", [other])
    fields += _field("Date", [_asked("date", marc.get("date"))])
    fields += _field("Physical Description", [_asked("phys_desc", " ".join(
        part for part in (tidy(physical), tidy(marc.get("dimensions"))) if part))])
    fields += _field("Subjects", [_asked("subjects", "; ".join(filter(None, map(tidy, marc.get("subjects") or ()))))])
    fields += _field("People", [_asked("people", "; ".join(filter(None, map(tidy, marc.get("people") or ()))))])
    notes = [_asked(f"note_{at}", tidy(note).replace("NumFolio->", "")) for at, note in enumerate(marc.get("notes") or ())]
    fields += _field("Notes", notes, "\n")
    if contents:                                # as they are: two works may have one name
        fields.append(Field(CONTENTS, contents, "\n"))
    fields += _field("Collection & Storage", [Text(_kept(storage))])
    return [Source("ktiv", "Ktiv", [Record(line if line.text else None, fields), *works])] if fields else []


def _library(external: Mapping, part: Optional[Mapping], part_name: str, stored: _Stored) -> list:
    """Oxford's part of a volume, or Cambridge's record."""
    out = []
    if part:
        folios = [tidy(one) for one in part.get("folio_range") or ()]
        folios = "–".join(dict.fromkeys(one for one in folios if one))
        fields = _field("Codicological Part", [Text(tidy(part_name))]) + _field("Folios", [Text(folios)])
        title, contents, provenance = (Text(tidy(part.get(key)), stored.of_oxford(part.get(key)), ask=f"part_{key}")
                           for key in ("title", "contents", "provenance"))
        fields += _field("Contents", [contents]) + _field("Provenance", [provenance])
        out.append(Source("oxford", "Oxford", [Record(title if title.text else None, fields)]))
    if external:
        fields = [one for key, value in external.items() for one in _field(str(key), [_asked(f"ext_{key}", value)])]
        if fields:
            out.append(Source("cambridge", "Cambridge", [Record(None, fields)]))
    return out


def _princeton(doc: Optional[Mapping], stored: Mapping) -> list:
    if not doc:
        return []
    kind, description = tidy(doc.get("document_type")), tidy(doc.get("description"))
    fields = _field("Document Type", [Text(kind, tidy(stored.get("document_type_he")))])
    fields += _field("Date", [Text(tidy(doc.get("inferred_date_display")) or tidy(doc.get("doc_date_standard")))])
    fields += _field("Tags", [Text(tidy(tag), href=f"tag:{tag}") for tag in doc.get("tags") or ()])
    line = Text(description, tidy(stored.get("description_he"))) if description else None
    if not (line or fields):
        return []
    return [Source("princeton", "Princeton Geniza Project", [Record(line, fields)], tidy(doc.get("pgp_url")))]


def _references(rows: Iterable) -> list:
    records = []
    for row in rows or ():
        entry, name = tidy(row.get("catalog_entry")), tidy(row.get("cat_acronym"))
        book = ", ".join(part for part in (tidy(row.get("catalog_author")), tidy(row.get("catalog_title"))) if part)
        line = " ".join(part for part in (name, entry) if part)
        if line:
            records.append(Record(Text(f"{line} ({book})" if book else line)))
    return [Source("references", "Catalog References", records)] if records else []


def _domains(rows: Iterable, hebrew: bool) -> list:
    from shared.fjms_service import qualify_domain_name
    rows = list(rows or ())
    parents = {row.get("parent_domain") for row in rows if row.get("parent_domain") != row.get("domain")}
    out = []
    for row in rows:
        name = tidy(row.get("domain"))
        if not name or name == "--" or name in parents:     # the narrower one says it
            continue
        parent = tidy(row.get("parent_domain"))
        shown = [tidy(row.get(key + "_heb")) if hebrew else "" for key in ("parent_domain", "domain")]
        said = " › ".join(dict.fromkeys(part for part in (shown[0] or parent, shown[1] or name) if part))
        out.append(Text(said, href=f"domain:{qualify_domain_name(name, parent or None)}"))
    return out


def _measured(data: Mapping, images: Iterable) -> list:
    labels = {f"C{one.get('fgp_image_number_id')}": tidy(one.get("folio_label")) for one in images or ()}
    order = {number: at for at, number in enumerate(labels)}
    out = []
    for row in data.get("computed") or ():
        height, lines, letters = _float(row.get("Written_Height_cm")), int(_float(row.get("Num_Lines"))), _float(row.get("Avg_Line_Height_Text_mm"))
        spacing = (10 * height - letters) / (lines - 1) if lines > 1 and height and letters else 0
        margins = tuple(row.get(f"{side}_Margin_cm") for side in ("Top", "Bottom", "Right", "Left"))
        number = tidy(row.get("FGP"))
        out.append(Measured(
            number, tidy(row.get("Image_Side")), labels.get(number, ""), _float(row.get("Page_Width_cm")),
            _float(row.get("Page_Height_cm")), _float(row.get("Written_Width_cm")), height,
            tuple(_float(one) for one in margins) if all(one is not None for one in margins) else (), lines,
            max(0.0, spacing), letters, _float(row.get("Text_Density_per10cm")), side if (side := tidy(row.get("Bifolio_Side"))) in ("Left", "Right") else ""))
    for row in data.get("blank_images") or ():
        number = tidy(row.get("FGP"))
        size = _float(row.get("Fragment_Width_cm")), _float(row.get("Fragment_Height_cm"))
        if all(size):
            out.append(Measured(number, "", labels.get(number, ""), *size))
    return sorted(out, key=lambda one: (order.get(one.fgp, len(order)), one.fgp))


def _catalogue_sizes(data: Mapping) -> list:
    out = []
    for row in data.get("catalog_sizes") or ():
        size = tuple(_float(row.get(key)) for key in ("SizeX_cm", "SizeY_cm", "InnerSizeX_cm", "InnerSizeY_cm"))
        if (all(size[:2]) or all(size[2:])) and size not in out:
            out.append(size)
    return out


def _facts(title: str, detail: Mapping, domains: list, meta: Mapping, doc: Optional[Mapping], stored: Mapping,
           material: str, hebrew: bool) -> list:
    records = detail.get("records") or ()
    marc, physical = meta.get("marc") or {}, meta.get("physical_metadata") or {}
    doc = doc or {}
    facts = _field("Content", [Text(tidy(title))])
    facts += _field("Domain", domains, " · ")
    facts += _field("Document Type", [Text(tidy(doc.get("document_type")), tidy(stored.get("document_type_he")))])
    facts += _field("Author", [Text(name, href=f"author:{name}") for name in (tidy(r.get("author_text")) for r in records) if name], "; ")
    facts += _field("Date", [
        *(Text(tidy(r.get("copy_date"))) for r in records), Text(tidy(marc.get("date")).rstrip(" ."), ask="date", note="Ktiv"),
        Text(tidy(doc.get("inferred_date_display")) or tidy(doc.get("doc_date_standard")), note="Princeton")], " · ")
    facts += _field("Place", [Text(tidy(r.get("copy_place"))) for r in records])
    said: dict = {}
    for values in (detail.get("fields") or {}).values():
        for category, rows in values.items():
            said.setdefault(category, []).extend(_values(rows, hebrew))
    facts += _field("Material", said.get("FragmentMaterial") or [Text(tidy(material) or tidy(physical.get("material")), word=True)])
    counts = [Counter(filter(None, (_number(r.get(key)) for r in records))) for key in ("num_folio", "num_bifolio")]
    given = [_number(physical.get(key)) for key in ("num_folio", "num_bifolio")]
    for label, count, one in zip(("Folios", "Bifolios"), counts, given):
        found = " / ".join(number for number, _times in count.most_common(3))
        facts += _field(label, [Text(found or one, note="by the catalogues")])
    for category, label in (("FragmentStatus", "Condition"), ("GenizahLanguages", "Language")):
        facts += _field(label, said.get(category) or ())
    script = [one for key in ("TypeOfScriptStyle", "TypeOfScriptPlace") for one in said.get(key) or ()]
    facts += _field("Script", script)
    facts += _field("Vocalization", said.get("TypeOfVocalization") or ())
    return facts


def _read(what: str, function, *args) -> Any:
    """One list; None where it cannot be read, so the others still show."""
    try:
        return function(*args)
    except Exception as e:
        logger.warning("The manuscript's %s could not be read: %s", what, e)
        return None


def gather(sys_id: str, *, title: str = "", meta: Optional[Mapping] = None, part: Optional[Mapping] = None,
           part_name: str = "", princeton: Optional[Mapping] = None, hebrew: bool = True,
           contents: Optional[codex_contents.Contents] = None, fjms: Any = None, nli: Any = None) -> Info:
    """What is known of *sys_id*. *meta*: its enriched record (``MetadataManager``), *part*: the Oxford part it
    belongs to, *princeton*: its document there, *contents*: what ``codex_contents.ask`` found; each is added when
    it comes."""
    if fjms is None:
        from shared.fjms_service import get_fjms_service
        fjms = get_fjms_service(thread_safe=True)
    if nli is None:
        from shared.nli_crossref_service import get_nli_crossref_service
        nli = get_nli_crossref_service(thread_safe=True)
    meta = dict(meta or {})
    marc = meta.get("marc") or {}
    here = fjms.is_available()
    detail = (_read("catalogue records", fjms.get_catalog_detail, sys_id) if here else None) or {}
    measures = (_read("measurements", fjms.get_measurements, sys_id) if here else None) or {}
    entries = (_read("bibliography", fjms.get_bibliography, sys_id) if here else None) or meta.get("bibliography") or ()
    domains = (_read("domains", fjms.get_domains, sys_id) if here else None) or ()
    references = meta.get("catalog_refs") or (_read("references", fjms.get_catalog_refs, sys_id) if here else None) or ()
    images = _read("photographs", nli.get_folio_images, sys_id) or []
    if not meta.get("physical_metadata"):
        meta["physical_metadata"] = _read("physical record", nli.get_physical_metadata, sys_id)
    own = codex_contents.lines_of(marc)
    if contents is None or own and tuple(own) != contents.lines:
        contents = _read("contents", codex_contents.kept, sys_id, marc) or codex_contents.Contents(tuple(own or ()))
    stored = _Stored(sys_id, hebrew, part)
    summary = measures.get("summary") or {}
    info = Info(sys_id, images=images, detail=detail, contents=_contents(contents),
                ask_contents="marc" in meta and not contents.whole)
    info.works = _works(contents, info.contents, hebrew)
    info.facts = _facts(title, detail, _domains(domains, hebrew), meta, princeton, stored.princeton,
                        summary.get("material") or "", hebrew)
    info.sources = (_sources(detail, stored, hebrew) + _princeton(princeton, stored.princeton)
                    + _library(meta.get("external_meta") or {}, part, part_name, stored)
                    + _ktiv(marc, meta.get("title") or "", meta.get("physical_desc") or "",
                            meta.get("collection_storage"), hebrew, info.contents, info.works.values()) + _references(references))
    of_works = [line for work in contents.works for line in work.get("bibliography") or ()]
    info.publications = publications(entries, [*(marc.get("bibliography") or ()), *of_works], hebrew)
    info.measured = _measured(measures, images)
    info.sizes = _catalogue_sizes(measures)
    info.size_category = tidy(summary.get("size_category"))
    return info
