# -*- coding: utf-8 -*-
"""The text a page sends to Parallels Search, handed over in this browser's user storage instead of
in the address.

Browse's "search for parallels", Quick View's Find Parallels and the empty search's "Search as a
passage in Parallels Search" put their text in the link (``/parallels?text=``). A Hebrew letter is
six characters encoded, and nginx refuses a request line over 8 KB (HTTP 414), so a long page never
reached Parallels Search. Now the text is kept here under a short random id, and the page goes to
``/parallels?handoff=<id>``. Parallels Search reads it back (``taken_parallels_text``) into its text
box.

* Reading a kept text does not remove it, so reloading that address shows the same text. The last
  HANDOFF_MAX are kept for HANDOFF_MAX_AGE. While they hold more than HANDOFF_TEXT_MAX characters
  between them, the oldest go first.
* One text is kept up to HANDOFF_TEXT_MAX characters (a whole manuscript can be more). The page
  says when it was cut.
* An id names a text only in the browser that kept it. Opened anywhere else (a shared address, or
  storage cleared), Parallels Search opens as it does with no text given, and says the text is gone.
* Where the storage refuses, the link carries the text as before, cut to what an address can hold
  (``shared/edition_target.py::parallels_url``).
"""
from __future__ import annotations

import logging
import re
import secrets
import time
from typing import NamedTuple, Optional

from shared.edition_target import parallels_url
from web.safe_storage import safe_user_get, safe_user_set

logger = logging.getLogger(__name__)

HANDOFF_KEY = 'parallels_text_handoff'
#: The address's parameter that names a kept text.
HANDOFF_PARAM = 'handoff'
#: How many texts are kept: two tabs sending at once both arrive, and a reload finds its own.
HANDOFF_MAX = 3
#: How long a kept text stays readable (seconds): a reload the next morning still finds it.
HANDOFF_MAX_AGE = 24 * 3600
#: The most one text carries, and the most all kept texts hold together (characters). A text
#: box's every edit goes back to the server whole, and a socket message over 1 MB closes the
#: connection: 200,000 Hebrew letters are about 400 KB.
HANDOFF_TEXT_MAX = 200_000

_ID_RE = re.compile(r'^[A-Za-z0-9_-]{8,32}$')


class HandedText(NamedTuple):
    """A kept text, and its length before it was cut to HANDOFF_TEXT_MAX (0 when it was not)."""
    text: str
    cut_from: int = 0


def _kept(now: float) -> list:
    """The kept texts still fresh, oldest first. Anything malformed is dropped."""
    kept = safe_user_get(HANDOFF_KEY, None)
    if not isinstance(kept, dict) or kept.get('schema_version') != 1:
        return []
    fresh = []
    for entry in kept.get('entries') or ():
        if not isinstance(entry, dict):
            continue
        at = entry.get('at')
        if (isinstance(entry.get('id'), str) and isinstance(entry.get('text'), str)
                and isinstance(at, (int, float)) and 0 <= now - at <= HANDOFF_MAX_AGE):
            fresh.append(entry)
    return fresh


def stage_parallels_text(text: Optional[str]) -> Optional[str]:
    """Keep *text* for Parallels Search. Returns the address to go to, or None when there is no
    text or the storage refused it. Sending the same text again reuses its id."""
    if not text or not text.strip():
        return None
    now = time.time()
    cut_from = len(text) if len(text) > HANDOFF_TEXT_MAX else 0
    text = text[:HANDOFF_TEXT_MAX]
    entries = _kept(now)
    same = next((e for e in entries if e['text'] == text), None)
    handoff_id = same['id'] if same else secrets.token_urlsafe(9)
    entries = [e for e in entries if e is not same]
    entries.append({'id': handoff_id, 'text': text, 'at': now, 'cut_from': cut_from})
    entries = entries[-HANDOFF_MAX:]
    while len(entries) > 1 and sum(len(e['text']) for e in entries) > HANDOFF_TEXT_MAX:
        entries.pop(0)
    if not safe_user_set(HANDOFF_KEY, {'schema_version': 1, 'entries': entries}):
        return None
    return f'/parallels?{HANDOFF_PARAM}={handoff_id}'


def taken_parallels_text(handoff_id: Optional[str]) -> Optional[HandedText]:
    """The text kept under *handoff_id* in this browser, or None when there is none (another
    browser, too old, pushed out by newer ones, or not an id at all). The text stays kept."""
    if not isinstance(handoff_id, str) or not _ID_RE.fullmatch(handoff_id):
        return None
    for entry in _kept(time.time()):
        if entry['id'] == handoff_id:
            cut_from = entry.get('cut_from')
            return HandedText(entry['text'], cut_from if isinstance(cut_from, int) else 0)
    return None


def parallels_address(text: Optional[str]) -> str:
    """Where a page's "search for parallels" goes: the text kept here, else (the storage refused)
    the text in the link, cut to what an address can hold."""
    address = stage_parallels_text(text)
    if address is not None:
        return address
    if text:
        logger.warning('Parallels Search handoff: the storage refused the text (%d characters); '
                       'the link carries what an address can hold', len(text))
    return parallels_url(text)


def open_parallels(text: Optional[str]) -> None:
    """Go to Parallels Search with *text* in its text box."""
    from nicegui import ui
    ui.navigate.to(parallels_address(text))
