# -*- coding: utf-8 -*-
"""Help describes MiDRASH-Dicta, the word places and the measuring tools in both apps and both languages, by the
labels on the screen; each only while it is there."""
from pathlib import Path

import pytest

from help_texts import label, shown

ROOT = Path(__file__).resolve().parents[1]
LOOK = ("Do not enlarge", "Enlarge the word where it stands", "Enlarge it in a corner of the image",
        "A light band along the line")
# What is on the image's tools and on the Puzzle, by the switch it needs.
MEASURE = ("Measure", "Set the scale by hand")
GAP = ("What fits in a gap", "Do these words fit?", "Copy a piece")
PUZZLE = ("Same scale", "True size")
LINES = ("Extend the lines", "Draw a line")
IMAGE = ('browse', 'images', 'words', 'measure', 'gap')
BOTH = [(app, lang) for app in ('web', 'desktop') for lang in ('en', 'he')]


def lost(text, names, lang):
    text = text.replace(':**', '**')
    return [name for name in names if label(name, lang) not in text]


@pytest.mark.parametrize('app, lang', BOTH)
def test_the_new_transcriptions_are_told_of_only_while_they_are_there(app, lang):
    text = shown(app, lang, 'automatic-transcriptions')
    assert lost(text, ("New results only", "New result"), lang) == []
    assert label("Matched in", lang)[:-2] + ' / ' + label("What's new", lang)[2:] in text
    assert 'Gemini 3.8 Flash' in text and '; V0.8' not in text
    assert ("New automatic readings (MiDRASH-Dicta)" if lang == 'en' else 'תעתיקים אוטומטיים חדשים') in text or app == 'web'
    assert not shown(app, lang, 'automatic-transcriptions', off=('readings',))


@pytest.mark.parametrize('app, lang', BOTH)
def test_the_word_places_are_told_of_only_while_they_are_there(app, lang):
    text = shown(app, lang, *IMAGE)
    assert lost(text, (*LOOK, "Words on image", "Show words on the image"), lang) == []
    assert lost(shown(app, lang, *IMAGE, off=('word_places',)), LOOK, lang) == list(LOOK)
    if app == 'desktop':
        assert lost(text, ("Word places on the images",), lang) == []


@pytest.mark.parametrize('app, lang', BOTH)
def test_the_marks_between_readings_are_told_of_only_while_they_are_there(app, lang):
    text = shown(app, lang, 'differences')
    assert lost(text, ("Where the readings differ",), lang) == [] and 'Kraken' in text
    assert not shown(app, lang, 'differences', off=('reading_differences',))


@pytest.mark.parametrize('app, lang', BOTH)
def test_the_models_that_found_the_places_are_credited_beside_the_citation(app, lang):
    text = shown(app, lang, 'cite')
    for credit in ('https://kraken.re', '10.5281/zenodo.21788410', 'isaacmg/kraken-genizah-segmenter', '10.5281/zenodo.22879549',
                   'Apache 2.0', '101132163', '101071829', 'Kiessling'):
        assert credit in text, credit
    assert 'kraken.re' not in shown(app, lang, 'cite', off=('word_places',))


@pytest.mark.parametrize('app, lang', BOTH)
def test_the_measuring_tools_are_told_of_only_while_they_are_there(app, lang):
    assert lost(shown(app, lang, *IMAGE), MEASURE + GAP, lang) == []
    assert lost(shown(app, lang, *IMAGE, off=('image_scale',)), MEASURE + GAP, lang) == list(MEASURE)
    assert lost(shown(app, lang, *IMAGE, off=('gap_tool',)), MEASURE + GAP, lang) == list(GAP)
    puzzle = ('puzzle', 'puzzle-sizes')
    assert lost(shown(app, lang, *puzzle), PUZZLE + LINES, lang) == []
    # The lines of the Puzzle need the places of the lines.
    assert lost(shown(app, lang, *puzzle, off=('word_places',)), PUZZLE + LINES, lang) == list(LINES)
    assert lost(shown(app, lang, *puzzle, off=('image_scale',)), PUZZLE + LINES, lang) == list(PUZZLE + LINES)


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_the_program_leaves_out_what_waits_for_a_switch_that_is_off(lang):
    """Help.html holds these parts between marks, which the window cuts (desktop/help_window.py)."""
    from desktop.help_window import _DIFFERENCES_PARTS, _GAP_PARTS, _SCALE_PARTS
    html = (ROOT / 'Help.html').read_text(encoding='utf-8')
    block = html[html.index(f'<!-- START_LANG_{lang.upper()} -->'):html.index(f'<!-- END_LANG_{lang.upper()} -->')]

    def missing(text, names):
        text = text.replace(':</strong>', '</strong>')
        return [name for name in names if f"<strong>{label(name, lang)[2:-2]}</strong>" not in text]

    assert missing(block, MEASURE + GAP + PUZZLE + LINES) == []
    assert missing(_SCALE_PARTS.sub('', block), MEASURE + GAP + PUZZLE + LINES) == list(MEASURE + PUZZLE + LINES)
    assert missing(_GAP_PARTS.sub('', block), MEASURE + GAP) == list(GAP)
    marks = ("Where the readings differ",)
    assert missing(block, marks) == [] and missing(_DIFFERENCES_PARTS.sub('', block), marks + MEASURE + GAP) == list(marks)
