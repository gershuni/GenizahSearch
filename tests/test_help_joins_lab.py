# -*- coding: utf-8 -*-
"""The desktop's Help on the Joins Lab names what its own lab says. (That each name is a text of the apps, the same
in both languages, is tests/test_help_names.py.)"""
import ast
import re
from pathlib import Path

import pytest

from help_texts import shown
from shared.genizah_translations import TRANSLATIONS

ROOT = Path(__file__).resolve().parents[1]
SECTIONS = ('joins-lab', 'joins-fragment', 'joins-visual', 'joins-fill', 'joins-search', 'joins-lines', 'joins-results',
            'joins-compare', 'joins-spacing', 'joins-keep')
NUMBER = ' ({n})'       # a box's label ends with it; the Help names the box without it
# The program's own, outside the lab: the buttons that lead to it, and a box of Browse.
OUTSIDE = {'Find joins', 'Browse by Shelfmark', 'Words on image', 'Joins Lab'}


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_desktops_help_names_what_its_lab_says(lang):
    said = set(OUTSIDE)
    for path in [*(ROOT / 'desktop').glob('joins_*.py'), ROOT / 'desktop' / 'join_workbench.py', ROOT / 'shared' / 'lab_measures.py']:
        said |= {node.value for node in ast.walk(ast.parse(path.read_text(encoding='utf-8')))
                 if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    known = {(text if lang == 'en' else TRANSLATIONS.get(text, text)).removesuffix(NUMBER) for text in said}
    names = re.findall(r'\*\*(.+?)\*\*', shown('desktop', lang, *SECTIONS))
    assert len(names) > 40
    assert [name for name in names if name not in known] == []


@pytest.mark.parametrize('app', ['web', 'desktop'])
@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_scale_is_described_only_while_the_images_have_one(app, lang):
    scale = TRANSLATIONS['Same scale'] if lang == 'he' else 'Same scale'
    assert scale in shown(app, lang, 'joins-compare') and shown(app, lang, 'joins-spacing')
    assert scale not in shown(app, lang, 'joins-compare', off=('image_scale',))
    assert not shown(app, lang, 'joins-spacing', off=('image_scale',))
