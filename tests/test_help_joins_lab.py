# -*- coding: utf-8 -*-
"""The Help Center's Joins Lab section names the page's buttons, cards and boxes as the page does."""
import re

import pytest

from shared.genizah_translations import TRANSLATIONS
from web.pages.help_joins_lab import JOINS_LAB_HELP, SCALE_HELP, joins_lab_help

# In bold, but the section's own words: the page's name in a sentence, and the tip's title.
OWN = {'Tip: the start and the end of a line.', 'מעבדת הצירופים', 'טיפ: תחילת שורה וסוף שורה.'}


def _names(lang):
    text = '\n'.join(body for _title, body in (*JOINS_LAB_HELP[lang], SCALE_HELP[lang]))
    return [re.sub(r'^\d\. ', '', name) for name in re.findall(r'\*\*(.+?)\*\*', text)]


@pytest.mark.parametrize('lang, known', [
    ('en', set(TRANSLATIONS)), ('he', set(TRANSLATIONS.values()))])
def test_a_name_in_bold_is_a_name_the_site_uses(lang, known):
    names = _names(lang)
    assert len(names) > 30
    assert [n for n in names if n not in known and n not in OWN] == []


def test_both_languages_have_the_same_sections_and_name_the_same_things():
    en, he = ((*JOINS_LAB_HELP[lang], SCALE_HELP[lang]) for lang in ('en', 'he'))
    assert len(en) == len(he)
    for (_t, a), (_u, b) in zip(en, he):
        assert a.count('\n- ') == b.count('\n- ')
    # Each English name's Hebrew is named too (a shared label, whichever of its keys)
    he_names = set(_names('he'))
    missing = [n for n in _names('en') if n in TRANSLATIONS and TRANSLATIONS[n] not in he_names
               and n != 'Joins Lab']     # in Hebrew with the article, in the sentence
    assert missing == []


# --- The desktop's Help.html ---------------------------------------------------------------------

# In bold, but the section's own words.
DESKTOP_OWN = {'Joins Lab', 'Tip: the start and the end of a line.', 'מעבדת הצירופים', 'טיפ: תחילת שורה וסוף שורה.'}


def _desktop_names(lang):
    from html import unescape
    from pathlib import Path
    page = (Path(__file__).resolve().parents[1] / 'Help.html').read_text(encoding='utf-8')
    block = page[page.index(f'<!-- START_LANG_{lang.upper()} -->'):page.index(f'<!-- END_LANG_{lang.upper()} -->')]
    section = block[block.index('<h2 id="joins-lab">'):]
    section = section[:section.index('</div>')]
    return [unescape(name) for name in re.findall(r'<b>(.+?)</b>', section) if not re.fullmatch(r'\d\.', name)]


NUMBER = ' ({n})'       # a box's label ends with it; the Help names the box without it


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_desktops_section_names_what_its_lab_says(lang):
    """Each name in bold is a text of the lab's own modules, or of the buttons that lead to it."""
    import ast
    from pathlib import Path
    root, said = Path(__file__).resolve().parents[1] / 'desktop', set()
    for path in [root / 'join_workbench.py', *root.glob('joins_*.py'), root.parent / 'shared' / 'lab_measures.py']:
        said |= {node.value for node in ast.walk(ast.parse(path.read_text(encoding='utf-8')))
                 if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    said |= {'Find joins', 'Browse by Shelfmark', 'Words on image'}       # Browse's own
    known = {(text if lang == 'en' else TRANSLATIONS.get(text, text)).removesuffix(NUMBER) for text in said}
    names = _desktop_names(lang)
    assert len(names) > 40
    assert [n for n in names if n not in known and n not in DESKTOP_OWN] == []


def test_the_desktops_section_names_the_same_things_in_both_languages():
    en, he = _desktop_names('en'), _desktop_names('he')
    words = {text.removesuffix(NUMBER): said.removesuffix(NUMBER) for text, said in TRANSLATIONS.items()}
    assert [words[n] for n in en if n in words and n != 'Joins Lab'] == [
        n for n in he if n not in DESKTOP_OWN and n != TRANSLATIONS['Joins Lab']]


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_scale_is_described_only_while_the_images_have_one(lang, monkeypatch):
    monkeypatch.delenv('IMAGE_SCALE_ENABLED', raising=False)
    assert joins_lab_help(lang) == JOINS_LAB_HELP[lang]
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    assert SCALE_HELP[lang] in joins_lab_help(lang) and joins_lab_help(lang)[-1] == JOINS_LAB_HELP[lang][-1]
