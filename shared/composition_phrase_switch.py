"""The COMPOSITION_PHRASE_CANDIDATES_ENABLED switch, without the engine.

With it on, the chunk method of Composition Search ranks a chunk's candidate pages by the
phrase and counts ``max_freq`` in pages holding the verified phrase
(``shared/composition_phrase.py``); with it off, ``max_freq`` counts the documents among a
chunk's first 50 that hold its words. Read on every call, so a web research worker (a child
process) and the desktop see the same value. Off by default on both apps. The "?" help
(``shared/option_help.py``) and the public API's description of ``max_freq``
(``web/search_api.py``) read it here, without importing the search engine.
"""
from __future__ import annotations

import os

SWITCH_ENV = "COMPOSITION_PHRASE_CANDIDATES_ENABLED"

# What max_freq counts, as /api/parallels reports it (request.max_freq_counts, switch on only).
COUNTS_WORDS = 'pages_with_words'
COUNTS_PHRASE = 'pages_with_phrase'


def phrase_candidates_enabled() -> bool:
    value = os.environ.get(SWITCH_ENV)
    return value is not None and value.strip().lower() in {'1', 'true', 'yes', 'on'}


def max_freq_counts() -> str:
    """What max_freq counts on this server now: pages holding the words, or the phrase."""
    return COUNTS_PHRASE if phrase_candidates_enabled() else COUNTS_WORDS
