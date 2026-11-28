"""The name of the book a FIST catalogue record was taken from.

FIST files a record taken from a book under source 600 ("Books"), with the book's
``CODE_Title.TitleId`` as the signature's SubId. The sidecar export used to keep only the
category, so every such record said "Books". This module builds the name instead, in the form the
owner approved on 2026-11-28: the authors' surnames, the book's title, the volume when it is one,
and the year, e.g. "Yeivin, The Hebrew Language Tradition as reflected in the Babylonian
Vocalization, vol. 1 (1985)". Titles keep FIST's own spelling. The Hebrew name uses the Hebrew
title and year when FIST has them, the English ones otherwise.

Used by scripts/export_fist_enrichment.py (a new export names the book) and
scripts/fix_fjms_source_names.py (renames the rows of an existing file).
"""
from __future__ import annotations

import sqlite3
from typing import Iterable, Optional

BOOKS_SOURCE_ID = 600   # CODE_Source "Books"; the SubId is a CODE_Title.TitleId

_ONES = "אבגדהוזחט"
_TENS = "יכלמנסעפצ"


def hebrew_numeral(n: int) -> str:
    """A volume number in Hebrew letters (1 -> א, 15 -> טו); digits from 100 on."""
    if not 0 < n < 100:
        return str(n)
    if n == 15:
        return "טו"
    if n == 16:
        return "טז"
    tens, ones = divmod(n, 10)
    return (_TENS[tens - 1] if tens else "") + (_ONES[ones - 1] if ones else "")


def _clean_title(title: Optional[str]) -> Optional[str]:
    if not title or not title.strip():
        return None
    text = title.strip().replace(" : ", ": ")
    if text.endswith(".") and not text.endswith(".."):
        text = text[:-1].rstrip()
    return text or None


def _surname(name: Optional[str]) -> Optional[str]:
    if not name or not name.strip():
        return None
    return name.split(",", 1)[0].strip() or None


def _join(names: list[str], hebrew: bool) -> str:
    if len(names) == 1:
        return names[0]
    head, last = names[:-1], names[-1]
    if hebrew:
        # The Hebrew "and" is a prefix; before a name in Latin letters it takes a hyphen.
        last = ("ו" if "֐" <= last[0] <= "׿" else "ו-") + last
        return ", ".join(head) + " " + last
    return ", ".join(head) + " and " + last


def format_book_name(*, title_eng: Optional[str], title_heb: Optional[str],
                     year_eng: Optional[str], year_heb: Optional[str], volume: Optional[int],
                     authors: Iterable[tuple[Optional[str], Optional[str]]]
                     ) -> Optional[tuple[str, str]]:
    """(English name, Hebrew name) of a book, or None when FIST gives it no title.

    ``authors`` are (EngDesc, HebDesc) pairs in FIST's order ("Gil, Moshe"); an author repeated
    is named once, and one with no Hebrew name keeps the English surname on the Hebrew side.
    """
    t_eng, t_heb = _clean_title(title_eng), _clean_title(title_heb)
    if not (t_eng or t_heb):
        return None
    eng_names: list[str] = []
    heb_names: list[str] = []
    for eng, heb in authors:
        # Each side falls back to the other language, so an author FIST names in one only is kept.
        s_eng = _surname(eng) or _surname(heb)
        if not s_eng or s_eng in eng_names:
            continue
        eng_names.append(s_eng)
        heb_names.append(_surname(heb) or s_eng)
    y_eng = (year_eng or "").strip() or (year_heb or "").strip()
    y_heb = (year_heb or "").strip() or (year_eng or "").strip()

    def build(names: list[str], title: str, vol: str, year: str, hebrew: bool) -> str:
        text = f"{_join(names, hebrew)}, {title}" if names else title
        if vol:
            text += vol
        if year:
            text += f" ({year})"
        return text

    has_volume = bool(volume) and int(volume) > 0
    vol_eng = f", vol. {int(volume)}" if has_volume else ""
    vol_heb = f", כרך {hebrew_numeral(int(volume))}" if has_volume else ""
    return (build(eng_names, t_eng or t_heb, vol_eng, y_eng, hebrew=False),
            build(heb_names, t_heb or t_eng, vol_heb, y_heb, hebrew=True))


def pick_titles(running_eng: Optional[str], running_heb: Optional[str],
                full_eng: Optional[str], acronym_eng: Optional[str],
                acronym_heb: Optional[str]) -> tuple[Optional[str], Optional[str]]:
    """(English title, Hebrew title) from a CODE_Title row: the running title, else the English
    full title, else the short name (acronym). ``FullTitleHeb`` is never used: FIST writes it as
    a whole citation ("author: title. city, publisher, year")."""
    def first(*values: Optional[str]) -> Optional[str]:
        return next((v.strip() for v in values if v and v.strip()), None)
    return first(running_eng, full_eng, acronym_eng), first(running_heb, acronym_heb)


def read_book_names(fist: sqlite3.Connection) -> dict[int, tuple[str, str]]:
    """{TitleId: (English name, Hebrew name)} for every FIST title that has a title.

    Cancelled author links (``CODE_TitleAuthor.IsCanceledCode`` = 1) are left out. Raises
    sqlite3.OperationalError when FIST lacks the title or author tables: a FIST without them
    must stop the build, not leave every book named "Books" again.
    """
    authors: dict[int, list[tuple[Optional[str], Optional[str]]]] = {}
    for title_id, eng, heb in fist.execute(
            "SELECT ta.TitleId, a.EngDesc, a.HebDesc "
            "FROM CODE_TitleAuthor ta JOIN CODE_Author a ON a.AuthorId = ta.AuthorId "
            "WHERE COALESCE(ta.IsCanceledCode, 0) = 0 "
            "ORDER BY ta.rowid"):
        authors.setdefault(title_id, []).append((eng, heb))
    names: dict[int, tuple[str, str]] = {}
    for (title_id, run_eng, run_heb, full_eng, acr_eng, acr_heb, y_eng, y_heb,
         volume) in fist.execute(
            "SELECT TitleId, RunningTitleEng, RunningTitleHeb, FullTitleEng, AcronymEng, "
            "AcronymHeb, TitleYearEng, TitleYearHeb, NumVolume FROM CODE_Title"):
        t_eng, t_heb = pick_titles(run_eng, run_heb, full_eng, acr_eng, acr_heb)
        name = format_book_name(title_eng=t_eng, title_heb=t_heb, year_eng=y_eng,
                                year_heb=y_heb, volume=volume,
                                authors=authors.get(title_id, ()))
        if name:
            names[title_id] = name
    return names
