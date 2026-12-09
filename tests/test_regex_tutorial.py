"""The regular-expression tutorial (shared/option_help.py, entry 'regex') says what the engine does.

Each line of the tutorial has a case here: patterns run through the real entry point,
``SearchEngine.execute_search(..., 'Regex')``, over a small Tantivy index built with the
production schema (tests/test_regex_mode_lossless.py's builder), and the pages each one must
find and must not find. A line added to the tutorial without a case fails
``test_every_line_of_the_tutorial_has_a_case``.
"""
import pytest

from shared import option_help as oh
from shared.indexer import build_main_schema
from tests.test_regex_mode_lossless import _engine, _index

DOCS = {
    'shalem': 'ברכה שלם לכם',
    'sim': 'שים לב',
    'space': 'אמר ש ם אחר',
    'linebreak': 'אמר ש\nם אחר',
    'hema': 'אמר המה',
    'hena': 'אמר הנה',
    'hila': 'אמר הלה',
    'shalom': 'אמר שלום',
    'cohanim': 'אמר כהנים',
    'cohanim_plene': 'אמר כוהנים',
    'hu': 'אמר הוא',
    'hu_double': 'אמר הווא',
    'ha': 'אמר הא',
    'two_letters': 'אב',
    'three_letters': 'אבג',
    'vshalom': 'אמר ושלום',
    'hashalom': 'אמר השלום',
    'repeat': 'הלך הלך',
    'no_repeat': 'הלך בא',
    'av': 'אב לכל',
    'abba': 'אבא לכל',
    'pointed': 'אמר שָׁלוֹם',
    'gershayim': 'אמר רמב"ם',
    'maqaf': 'בית־המקדש',
    'line_two': 'אמר\nברכה',
    'starts': 'ברכה אחת',
    'full_stop': 'אמר ש. לכם',
    'brackets_run': 'אמר של[ו]ם',     # a multi-page document, as the corpus has for each manuscript
}


@pytest.fixture(scope='module')
def engine():
    return _engine(main=_index(DOCS, build_main_schema()))


def _found(engine, pattern):
    return {r['uid'] for r in engine.execute_search(pattern, 'Regex', 0, corpus_scope='genizah')}


# label of the tutorial line (or the start of an unlabelled one) -> [(pattern, finds, not)]
CASES = {
    '.': [('ש.ם', {'shalem', 'sim', 'space'}, {'linebreak'})],
    '[ ]': [('ה[מנ]ה', {'hema', 'hena'}, {'hila'}),
            ('ה[א-ת]ה', {'hema', 'hena', 'hila'}, set())],
    '[^ ]': [('ש[^א]ם', {'linebreak', 'space', 'shalem'}, set())],
    '?': [('שלו?ם', {'shalem', 'shalom'}, set())],
    '*': [('כו*הנים', {'cohanim', 'cohanim_plene'}, set())],
    '+': [('הו+א', {'hu', 'hu_double'}, {'ha'})],
    '{n,m}': [('^[א-ת]{3,5}$', {'three_letters'}, {'two_letters'})],
    '|': [('שלום|שלם', {'shalom', 'shalem'}, set())],
    '( )': [('(ו|ה)?שלום', {'shalom', 'vshalom', 'hashalom'}, set()),
            (r'(\w+) \1', {'repeat'}, {'no_repeat'})],
    '\\b': [(r'\bאב\b', {'av'}, {'abba'}),
            (r'\bלו', {'pointed'}, set()),              # after the shin's niqqud
            (r'\bם\b', {'gershayim'}, set()),           # after the gershayim
            (r'\bהמקדש', {'maqaf'}, set())],             # after the maqaf
    '\\w, \\s': [(r'ש\wם', {'shalem'}, {'space'}),
                 (r'ש\sם', {'space', 'linebreak'}, {'shalem'})],
    '^, $': [('^ברכה', {'starts', 'shalem'}, {'line_two'}),
             ('(?m)^ברכה', {'line_two', 'starts'}, set()),
             ('לכם$', {'shalem', 'full_stop'}, set())],
    '\\ before a sign': [(r'ש\.', {'full_stop'}, {'shalem', 'sim'})],
    'The text is read as transcribed': [('שלום', {'shalom'}, {'pointed'})],
    'A pattern with [ or ]': [('שלום', {'brackets_run'}, set()),
                              (r'של\[ו\]ם', {'brackets_run'}, set()),
                              ('ש[ל]ום', set(), {'brackets_run'})],
}


@pytest.mark.parametrize('label, pattern, finds, not_found',
                         [(label, *case) for label, cases in CASES.items() for case in cases])
def test_the_tutorial_says_what_the_engine_does(engine, label, pattern, finds, not_found):
    found = _found(engine, pattern)
    assert finds <= found, f'{label}: {pattern!r} misses {finds - found}'
    assert not (not_found & found), f'{label}: {pattern!r} also finds {not_found & found}'


@pytest.mark.parametrize('example', ['ש.ם', 'ה[מנ]ה', 'שלו?ם', 'כו*הנים', 'הו+א', '[א-ת]{3,5}',
                                     'שלום|שלם', '(ו|ה)?שלום', r'\bאב\b', '(?m)', r'\.', r'\1'])
def test_each_example_is_in_the_tutorial(example):
    """The examples tested above are the tutorial's own."""
    text = ' '.join(ln.text for ln in oh.entry('regex').lines)
    assert example in text


def test_every_line_of_the_tutorial_has_a_case():
    for ln in oh.entry('regex').lines:
        assert any(ln.label == key or (not ln.label and ln.text.startswith(key)) for key in CASES), (
            f'no case for {ln.label or ln.text!r}')
