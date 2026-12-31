# -*- coding: utf-8 -*-
"""Where Browse by Identification begins, in both apps: the subjects, works, authors and features its
start page offers, and how many manuscripts each one lists.

Each choice (``StartChoice``) is one filter of ``FjmsService.get_browse_results``, so what a reader
gets by pressing it is what the page's own filters would list. The numbers are that list's own total
(``numbers``), never written here: they follow the catalogue file.

A subject has a manuscript to show for it (``sample``, its first image) and the part of that image
worth showing (``crop``: left, top, right, bottom, as shares of the image). That part is kept with the
code, so it is there at once and with no network: ``picture_file``, which
``scripts/build_subject_pictures.py`` writes. A tile of another shape shows its middle.

Labels are English, the keys of ``shared/genizah_translations.py``.

Pure: no Qt, no NiceGUI.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: ``numbers``'s key for the whole list.
ALL = ('all', '')
#: The subjects' pictures, a JPEG each. The manuscripts are the Katz Center's; the University of Pennsylvania Libraries
#: provide the photographs and mark each "No Copyright - United States".
PICTURES = Path(__file__).resolve().parent / 'subject_pictures'


@dataclass(frozen=True)
class StartChoice:
    """One thing to press. ``kind`` is the filter: a ``domain`` (its name in the catalogue), a
    ``work`` (title id), an ``author`` (person id), or ``criteria`` (``value`` names it, ``criteria``
    is the filter)."""
    kind: str
    value: str
    label: str
    icon: str = ''
    sample: str = ''
    crop: tuple = ()
    criteria: dict = field(default_factory=dict, hash=False)

    @property
    def key(self) -> tuple:
        return self.kind, self.value

    def filters(self) -> dict:
        """What ``get_browse_results`` is asked."""
        return {self.kind: self.criteria if self.kind == 'criteria' else self.value}


def _subject(domain: str, label: str, sample: str, *crop: float) -> StartChoice:
    return StartChoice('domain', domain, label, sample=sample, crop=crop)


def _feature(name: str, label: str, icon: str, **criteria) -> StartChoice:
    return StartChoice('criteria', name, label, icon=icon, criteria=criteria)


#: The subjects, in the order of the page.
SUBJECTS = (
    _subject('Bible: Texts and Translations', 'Bible and translations', '990001932460205171', .12, .05, .92, .55),
    _subject('Rabbinic Literature', 'Talmud and Midrash', '990001933440205171', .02, .08, .98, .95),
    _subject('Halakhic Literature and Talmudic Commentaries', 'Halakha', '990001933870205171', .05, .42, .97, .95),
    _subject('Liturgy and Brakhot', 'Prayers and blessings', '990053956590205171', .03, .25, .97, .72),
    _subject('Piyyut', 'Piyyut', '990053957080205171', .05, .03, .95, .52),
    _subject('Philology', 'Hebrew grammar', '990001933300205171', .02, .03, .98, .97),
    _subject('Letters', 'Letters', '990053958390205171', .02, .02, .98, .75),
    _subject('Personal Status Documents and Legal documents', 'Legal documents',
             '990053958250205171', .02, .40, .98, .92),
    _subject('Medicine', 'Medicine', '990053965690205171', .05, .03, .95, .55),
    _subject('Occult Sciences', 'Magic and amulets', '990053958870205171', .05, .05, .80, .45),
    _subject('Philosophy, Theology, Ethical literature', 'Philosophy and ethics',
             '990001935130205171', .02, .03, .98, .80),
    _subject('Teaching Aids,Pen Trials,Writing Exercises,Scribblings,Jotting', 'Writing exercises',
             '990053959100205171', .05, .10, .95, .72),
)
WORKS = (
    StartChoice('work', '7267', 'Mishneh Torah'),
    StartChoice('work', '7368', 'Hilkhot ha-Rif'),
    StartChoice('work', '7357', 'Tafsir of Saadiah Gaon'),
    StartChoice('work', '7385', 'Halakhot Gedolot'),
    StartChoice('work', '7514', 'Guide for the Perplexed (Arabic)'),
)
AUTHORS = (
    StartChoice('author', '660', 'Maimonides'),
    StartChoice('author', '861', 'Saadiah Gaon'),
    StartChoice('author', '708', 'Isaac Alfasi (Rif)'),
    StartChoice('author', '826', 'Japheth b. Eli'),
    StartChoice('author', '157', 'Samuel b. Hofni Gaon'),
)
FEATURES = (
    _feature('illustration', 'With illustrations', 'image', attributes={'values': ['illustration']}),
    _feature('babylonian', 'Babylonian vocalization', 'text_fields', vocal_type={'values': ['Babylonian']}),
    _feature('before-1000', 'Dated before the year 1000', 'event', period={'max': 1000}),
    _feature('colophon', 'With a colophon', 'history_edu', attributes={'values': ['colophon']}),
    _feature('palestinian', 'Palestinian vocalization', 'text_fields', vocal_type={'values': ['Palestinian']}),
    _feature('palimpsest', 'Palimpsests', 'layers', attributes={'values': ['palimpsest']}),
)
CHOICES = SUBJECTS + WORKS + AUTHORS + FEATURES


def picture_file(choice: StartChoice) -> Path:
    """The file of a subject's picture: the part of its manuscript's image worth showing."""
    return PICTURES / f'{choice.sample}.jpg'


def numbers(service: Any, narrowed: Optional[dict] = None, *, universe: Any = None) -> dict:
    """``{choice.key: how many manuscripts it lists}`` for every choice, and ``ALL``'s: the whole list.

    ``narrowed``: other arguments of ``get_browse_results`` the reader already has on (a library, PGP);
    ``universe``: the whole corpus, as the list takes it. A count that fails is None (the page then
    shows no number) and the others stand. Blocking: call it off the UI thread / event loop."""
    asked, found = {ALL: {}, **{c.key: c.filters() for c in CHOICES}}, {}
    for key, filters in asked.items():
        try:
            listed = service.get_browse_results(**{**(narrowed or {}), **filters}, limit=1, universe=universe)
            found[key] = None if listed.get('error') else int(listed['total'])
        except Exception as exc:   # noqa: BLE001 -- this number alone is not known
            logger.warning('start choices: %s could not be counted: %s', key, exc)
            found[key] = None
    return found
