# -*- coding: utf-8 -*-
"""What the Data Manager and the research-data update say, in the reader's language.

* :func:`ltr` keeps a figure with its unit, a file name with its version, or any other
  left-to-right run in order inside a right-to-left sentence (a left-to-right isolate,
  U+2066 ... U+2069). In a Hebrew window "2050.4 MB to download" otherwise read
  "MB to download 2050.4". In English nothing is added.
* :func:`size_text` is a size in MB (GB from 1 GB up), isolated.
* :func:`network_reason` turns a ``requests`` error into a short sentence (the connection was
  lost; the server did not answer in time; the server refused); the exception itself goes to
  the log, never to the screen.
* :func:`detail_text` translates the detail a row's status carries
  (``shared/data_catalog.py::decide`` and ``inspect_artifact`` write it in English).
"""
from __future__ import annotations

import logging
import re

import requests

import genizah_core
from genizah_core import tr

logger = logging.getLogger("genizah." + __name__)

LRI = "⁦"     # left-to-right isolate
PDI = "⁩"     # pop directional isolate
FSI = "⁨"     # first-strong isolate


def rtl() -> bool:
    return genizah_core.CURRENT_LANG == 'he'


def ltr(text) -> str:
    """``text`` in a left-to-right isolate when the window is right to left; as is otherwise."""
    text = str(text)
    return f"{LRI}{text}{PDI}" if text and rtl() else text


def isolated(text) -> str:
    """``text`` in an isolate of its own direction when the window is right to left: inside a
    left-to-right line, Hebrew words there no longer pull the neighbouring arrow and number into
    their run (which shows "2.0.0 → מותקן" for "מותקן → 2.0.0")."""
    text = str(text)
    return f"{FSI}{text}{PDI}" if text and rtl() else text


def mb_number(n: int) -> str:
    return f"{n / (1024 * 1024):.1f}"


def size_text(n: int) -> str:
    """``n`` bytes as "12.3 MB", or "9.6 GB" from 1 GB up, isolated; "" for 0."""
    if not n:
        return ""
    if n >= 1024 ** 3:
        return ltr(f"{n / 1024 ** 3:.1f} GB")
    return ltr(f"{mb_number(n)} MB")


def amount_text(done: int, total: int) -> str:
    """"1.2 GB of 4.8 GB": how far a download is, each figure isolated."""
    return tr("{done} of {total}").format(done=size_text(done) or ltr("0.0 MB"),
                                          total=size_text(total) or ltr("0.0 MB"))


# ── Network errors ──────────────────────────────────────────────────


def _timed_out(e: BaseException) -> bool:
    """A timeout, including the one ``requests`` reports mid-stream as a ConnectionError
    around urllib3's ReadTimeoutError."""
    if isinstance(e, requests.exceptions.Timeout):
        return True
    try:
        from urllib3.exceptions import ReadTimeoutError
    except ImportError:                                              # pragma: no cover
        return False
    return any(isinstance(a, ReadTimeoutError) for a in getattr(e, 'args', ()))


def network_reason(e: BaseException, started: bool = True) -> str:
    """A plain sentence for a ``requests`` error. ``started``: the download had begun (a
    dropped connection was lost, rather than never made). The exception is logged here."""
    logger.warning("Data download: network error: %r", e)
    if _timed_out(e):
        return tr("the server did not answer in time.")
    if isinstance(e, requests.exceptions.HTTPError):
        code = getattr(getattr(e, 'response', None), 'status_code', None)
        if code:
            return tr("the server refused the download ({code}).").format(code=ltr(f"HTTP {code}"))
        return tr("the server refused the download.")
    if isinstance(e, (requests.exceptions.ConnectionError, requests.exceptions.ChunkedEncodingError)):
        return tr("the connection was lost.") if started else tr("could not connect to the server.")
    return tr("an unexpected network problem.")


# ── A row's detail ──────────────────────────────────────────────────

#: Details written in full by shared/data_catalog.py.
_FIXED = (
    "not installed",
    "not a database",
    "installed version is newer than the update list",
    "downloaded copy; the update list does not offer it now",
    "no search index on this computer",
    "built on this computer (no build record)",
    "no letter-level index on this computer",
    "the update list's copy is for another version of the app",
    "built on this computer, with the V0.7 transcriptions",
    "built on this computer",
)
#: Details with a value: (pattern, key). The key's one placeholder takes the value, isolated.
_FILLED = (
    (re.compile(r"^version (?P<v>.+) available$"), "version {version} available"),
    (re.compile(r"^downloaded, built (?P<v>.+)$"), "downloaded, built {date}"),
)
#: Details that end in a technical reason (kept, isolated, after the translated words).
_PREFIXED = (
    ("damaged: ", "damaged"),
    ("cannot be read: ", "cannot be read"),
    ("could not be inspected: ", "could not be inspected"),
)


def detail_text(detail: str) -> str:
    """``detail`` in the reader's language; a detail this module does not know stays as is."""
    if not detail:
        return ""
    if detail in _FIXED:
        return tr(detail)
    for pattern, key in _FILLED:
        m = pattern.match(detail)
        if m:
            name = re.search(r"\{(\w+)\}", key).group(1)
            return tr(key).format(**{name: ltr(m.group('v'))})
    for prefix, key in _PREFIXED:
        if detail.startswith(prefix):
            return f"{tr(key)}: {ltr(detail[len(prefix):])}"
    return detail
