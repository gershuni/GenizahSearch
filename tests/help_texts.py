# -*- coding: utf-8 -*-
"""For the tests that ask what Help says: the text of its sections, as one app shows it in one language."""
from __future__ import annotations

from shared import help_source
from shared.genizah_translations import TRANSLATIONS


def shown(app: str, lang: str, *names: str, off: tuple = ()) -> str:
    """The Markdown of the sections *names* (all when none is given), with the switches *off* off and the rest on.
    A section that is not there at all is left out."""
    tr = (lambda text: TRANSLATIONS.get(text, text)) if lang == 'he' else str
    parts = [part for page in help_source.pages(app, lang, lambda name: name not in off, tr) for part in page.parts]
    return '\n\n'.join(part.text for part in parts if not names or part.anchor in names)


def label(text: str, lang: str) -> str:
    """What the screen says for *text*, in bold as Help writes it."""
    return f"**{(TRANSLATIONS[text] if lang == 'he' else text).rstrip(':')}**"
