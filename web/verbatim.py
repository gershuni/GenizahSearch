# -*- coding: utf-8 -*-
"""Text a reader must see as written: a browser's translation of the page leaves it alone.

A visitor whose browser translates the site (Chrome's Google Translate, Edge, Safari) reads the
interface in their own language, and that stays available. The manuscripts' text, shelfmarks,
the dictionaries' headwords, forms and quotations, and the query a reader typed are not
interface: translated, they are wrong, and a translator also moves them around inside the
sentence they sit in (a session recording, 2026-12, showed an English results page translated
into Hebrew with the query out of place). Every element that shows one carries HTML's own
``translate="no"``, which those translators honour; the sentence around it stays translatable.

A translation of a manuscript (an edition's English, say) is prose a reader may want in their
own language, and is left translatable.
"""
from __future__ import annotations

# Inside an HTML string.
ATTR = 'translate="no"'
# For NiceGUI's ``.props()``.
PROPS = 'translate=no'


def verbatim(element, when: bool = True):
    """``element`` marked ``translate="no"`` (unless ``when`` is false, as for a translation);
    returns it, to chain."""
    return element.props(PROPS) if when else element
