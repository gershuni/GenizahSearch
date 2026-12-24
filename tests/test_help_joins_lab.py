# -*- coding: utf-8 -*-
"""The Help Center's Joins Lab section names the page's buttons, cards and boxes as the page does."""
import re

import pytest

from shared.genizah_translations import TRANSLATIONS
from web.pages.help_joins_lab import JOINS_LAB_HELP

# In bold, but the section's own words: the page's name in a sentence, and the tip's title.
OWN = {'Tip: the start and the end of a line.', 'מעבדת הצירופים', 'טיפ: תחילת שורה וסוף שורה.'}


def _names(lang):
    text = '\n'.join(body for _title, body in JOINS_LAB_HELP[lang])
    return [re.sub(r'^\d\. ', '', name) for name in re.findall(r'\*\*(.+?)\*\*', text)]


@pytest.mark.parametrize('lang, known', [
    ('en', set(TRANSLATIONS)), ('he', set(TRANSLATIONS.values()))])
def test_a_name_in_bold_is_a_name_the_site_uses(lang, known):
    names = _names(lang)
    assert len(names) > 30
    assert [n for n in names if n not in known and n not in OWN] == []


def test_both_languages_have_the_same_sections_and_name_the_same_things():
    en, he = JOINS_LAB_HELP['en'], JOINS_LAB_HELP['he']
    assert len(en) == len(he)
    for (_t, a), (_u, b) in zip(en, he):
        assert a.count('\n- ') == b.count('\n- ')
    # Each English name's Hebrew is named too (a shared label, whichever of its keys)
    he_names = set(_names('he'))
    missing = [n for n in _names('en') if n in TRANSLATIONS and TRANSLATIONS[n] not in he_names
               and n != 'Joins Lab']     # in Hebrew with the article, in the sentence
    assert missing == []
