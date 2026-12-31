# -*- coding: utf-8 -*-
"""The catalogue records without pages whose manuscript has its pages under another record: ``same_manuscript.csv``.

The catalogue has some manuscripts twice: under the number they are kept by, with NLI's images and their
transcriptions, and under a second number, with FGP's catalogue entries and transcriptions and no image
(``Yevr. II A 157/1`` is ``Ms. EVR II A 157``, ``T-S Loan Collection 77`` is ``T-S Misc.35.77``). The list is made
by ``scripts/build_same_manuscript.py``, which says when two records are in it.

- The page map gives the record without pages the pages of the other (``joined``), so Browse, the viewers and the
  Reading Desk show it with its text, and NLI's image list is asked for by the other's number (``with_pages``).
  Its catalogue entries stay its own.
- FGP's transcriptions of the one are the other's too (``also``; ``shared/fgp_service.py``).

A record that has pages of its own is left alone, whatever the list says. No Qt, no NiceGUI.
"""
from __future__ import annotations

import functools
import logging
from csv import Error, reader
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

LOGGER = logging.getLogger(__name__)
_FILE = Path(__file__).with_name("same_manuscript.csv")
HEADER = ["sys_id", "pages_sys_id", "by"]


@functools.lru_cache(maxsize=1)
def listed() -> Dict[str, str]:
    """``{the record without pages: the record with them}``; empty where the file is missing or damaged: each
    record then shows what it has itself, as before."""
    try:
        with open(_FILE, encoding="utf-8", newline="") as f:
            rows = reader(f)
            if next(rows, None) != HEADER:
                raise ValueError("not the list")
            return {sys_id: pages for sys_id, pages, _by in rows}
    except (OSError, ValueError, Error) as e:          # ValueError: also bytes that are not UTF-8, a short row
        LOGGER.warning("%s could not be read, no records are joined: %s", _FILE.name, e)
        return {}


@functools.lru_cache(maxsize=1)
def _without_pages() -> Dict[str, str]:
    return {pages: sys_id for sys_id, pages in listed().items()}


def also(sys_id: Any) -> str:
    """The manuscript's other record, whichever of the two is given; '' for a manuscript with one."""
    sys_id = str(sys_id or "")
    return listed().get(sys_id) or _without_pages().get(sys_id, "")


def both_records(sys_ids: Iterable[Any]) -> Set[Any]:
    """*sys_ids* and the other record of each manuscript that has two: a manuscript left out by one of its records
    (the one a Parallels Search begins from, a shelfmark picked to exclude) is left out by the other too."""
    sys_ids = set(sys_ids)
    return sys_ids | {other for other in map(also, sys_ids) if other}


def is_second_record(sys_id: Any) -> bool:
    """A record without pages, whose manuscript has them under another."""
    return str(sys_id or "") in listed()


def with_pages(sys_id: Any) -> Any:
    """The record that has the manuscript's pages, and so its images at NLI; *sys_id* itself for every other. An
    image list is asked for by it, so that page n's text and image n are of one record."""
    return listed().get(str(sys_id or ""), sys_id)


def with_other_records(sys_ids: Iterable[str]) -> List[str]:
    """*sys_ids* and, after them, the other record of each manuscript the catalogue has twice."""
    sys_ids = list(sys_ids)
    return list(dict.fromkeys([*sys_ids, *filter(None, map(also, sys_ids))]))


def of_either_record(sys_ids: Optional[Iterable[str]], found: Set[str]) -> Set[str]:
    """Those of *sys_ids* (None: of all) where either of the manuscript's records is in *found*: both show the text."""
    either = both_records(found)
    return either if sys_ids is None else either.intersection(sys_ids)


def of_manuscript(query: Any, sys_id: Any) -> Any:
    """A Supabase *query* kept to the manuscript's rows, under either of its records: a correction or a comment on a
    page of the one is on the same page of the other."""
    other = also(sys_id)
    return query.in_("sys_id", [str(sys_id), other]) if other else query.eq("sys_id", sys_id)


_joined: Optional[Tuple[dict, dict]] = None


def joined(page_map: Dict[str, Any]) -> Dict[str, Any]:
    """*page_map* with the records without pages given their manuscript's, after all the others, so that a page
    looked up by its image is still the record's it was made for. *page_map* itself is left as it is."""
    global _joined
    if not page_map:
        return page_map
    last = _joined
    if last is None or last[0] is not page_map:
        more = {sys_id: page_map[pages] for sys_id, pages in listed().items()
                if not page_map.get(sys_id) and page_map.get(pages)}
        last = _joined = (page_map, {**page_map, **more} if more else page_map)
    return last[1]
