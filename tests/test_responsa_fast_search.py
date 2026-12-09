"""Where a line or AND query's match can start (shared/responsa_match.py: _LineSearch,
_AndSearch): the fast search returns the match the check pattern's own search returns.

compile_check() is compared with compile_check(fast=False) -- the pattern tried at every
position -- on both regex runtimes, by span and every group's span, from every position
and with an end. The character-set facts the argument rests on are checked here too, on
both engines, so an engine upgrade that changes one fails here rather than in a row.
"""
import json
import random
import re
import zlib

import pytest

import shared.search_engine as se
import shared.responsa_match as rm
from shared.responsa import parse_responsa_query, extract_per_pair_gaps, _parse_line_break_query
from shared.responsa_match import CompiledResponsa, compile_components, compile_line_groups
from shared.search_regex import compile as compile_search_regex, isolated_matching, matched_chars

RUNTIMES = ['re', 'regex']


def _and(query, **opts):
    comps = parse_responsa_query(query)
    return compile_components(comps, dict({'responsa_mode': True, 'within_document': True}, **opts),
                              None, 0, extract_per_pair_gaps(query),
                              query_has_brackets=se._query_has_brackets(query))


def _line(query, **opts):
    groups, gaps = _parse_line_break_query(query)
    return compile_line_groups(groups, gaps, dict({'responsa_mode': True}, **opts), None)


def _all_chars():
    return ''.join(chr(c) for c in range(0x110000) if not 0xD800 <= c <= 0xDFFF)


# --- The facts the argument rests on, on both engines -----------------------------------

def test_the_scanner_inserter_holds_every_character_the_check_inserter_matches():
    check = matched_chars(se.MARK_TOLERANT_INSERTER.rstrip('*'), re.IGNORECASE)
    scan = matched_chars(rm._SCAN_INSERTER.rstrip('*'), 0)
    assert check <= scan
    # No more than that: the scanner stays a close superset.
    assert scan == check
    # The window cut reads the same set.
    assert rm._SCAN_INSERTER_CHARS == scan


def test_a_scanned_form_character_matches_only_itself_under_ignorecase():
    chars = ''.join(sorted(rm._SCAN_FORM_CHARS))
    cls = '[' + ''.join(re.escape(c) for c in chars) + ']'
    # Nothing outside the set matches a character of it ...
    assert matched_chars(cls, re.IGNORECASE) == rm._SCAN_FORM_CHARS
    # ... and inside it each one matches only itself.
    for c in chars:
        p = compile_search_regex(re.escape(c), re.IGNORECASE)
        assert p._compiled.findall(chars) == [c]
        assert p._stdlib.findall(chars) == [c]


def test_a_star_or_a_cased_letter_is_not_scanned():
    assert rm._scan_forms(_and('שמעון AND לוי').plans[0]) == ['שמעון']
    assert rm._scan_forms(_and('שמעו* AND לוי').plans[0]) is None
    assert rm._scan_forms(_and('Simon AND לוי').plans[0]) is None


def test_whitespace_is_the_same_set_in_both_engines_and_in_strip():
    # _LineSearch walks back over a blank line with str.strip; ^\s* crosses it.
    space = {c for c in _all_chars() if c.isspace()}
    for flags in (0, re.IGNORECASE | re.MULTILINE):
        assert matched_chars(r'\s', flags) == space
    assert all(c.strip() == '' for c in space)
    assert all(c.strip() == c for c in ('א', '"', '\u05b4', '\u200f', 'x'))


@pytest.mark.parametrize('sep', ['\r', '\x0b', '\x0c', '\x1c', '\x1d', '\x1e', '\x85', '\u2028', '\u2029'])
def test_a_line_starts_only_after_a_newline_and_dot_crosses_every_other_separator(sep):
    flags = re.IGNORECASE | re.MULTILINE
    caret = compile_search_regex('^ב', flags)
    dot = compile_search_regex('א.ב', flags)
    for engine in (caret._compiled, caret._stdlib):
        assert engine.search('א' + sep + 'ב') is None
        assert engine.search('א\nב') is not None
    for engine in (dot._compiled, dot._stdlib):
        assert engine.search('א' + sep + 'ב') is not None
        assert engine.search('א\nב') is None


# --- A long text read in windows ----------------------------------------------------------

def _scanner(query):
    return rm.body_scanner(_and(query).plans[0])


# One form inside another (an OR group): the window's last run may hold a later start
# that fits in the window and an earlier one that does not.
WINDOW_WORDS = {'#כהן AND לוי': ['כהן', 'וכהן', 'הכהן', 'כ""הן'],
                '(אבות/בו) AND לוי': ['אבות', 'בו', 'אבו', 'אב""ות', 'ב"ו'],
                '(אבות/בו/גג) AND לוי': ['אבות', 'בו', 'אבו', 'גג', 'אב""ות', 'ב"ו']}


def _window_texts(seed, n, words):
    rnd = random.Random(seed)
    pieces = words + ['כה' + chr(0x0345) + 'ן', '"', '""""', chr(0x05b4),
              ' ', '\n', 'א', 'ב', 'כ', 'ה', 'ן', 'x']
    return [''.join(rnd.choice(pieces) for _ in range(rnd.randint(0, 60))) for _ in range(n)]


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('window', [1, 2, 3, 5, 8, 13])
@pytest.mark.parametrize('query', list(WINDOW_WORDS))
def test_a_text_read_in_windows_gives_every_start(query, window, runtime):
    whole = _scanner(query)
    assert whole.window is not None           # native: the window applies
    small = _scanner(query)
    small.window = window
    if small._part is not None:
        small._part.window = window
    texts = _window_texts(window, 200, WINDOW_WORDS[query]) + [
        'כהן' * 9, '"' * 40 + 'כהן', 'הכהן' + '"' * 30 + 'כהן', 'x אבות', 'x ' * 5 + 'אבות']
    for text in texts:
        want = _run(runtime, lambda: whole.starts(text))
        assert _run(runtime, lambda: small.starts(text)) == want, text
        for pos in range(len(text) + 1):
            assert _run(runtime, lambda: small.first(text, pos)) == \
                _run(runtime, lambda: whole.first(text, pos)), (text, pos)


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('query', list(WINDOW_WORDS) + ['(אבות/גג) AND לוי'])
def test_forms_looked_for_by_their_shared_part_give_every_start(query, runtime):
    forms = rm._scan_forms(_and(query).plans[0])
    by_part = rm._Scanner(forms)
    plain = rm._Scanner(forms, by_part=False)
    assert (by_part._part is None) == (query.startswith(('(אבות/גג)', '(אבות/בו/גג)')))
    words = WINDOW_WORDS.get(query, ['אבות', 'גג', 'ג"ג'])
    for text in _window_texts(len(query), 300, words) + ['x אבות', 'וכהן' * 5]:
        assert _run(runtime, lambda: by_part.starts(text)) == _run(runtime, lambda: plain.starts(text)), text
        for pos in range(len(text) + 1):
            assert _run(runtime, lambda: by_part.first(text, pos)) == \
                _run(runtime, lambda: plain.first(text, pos)), (text, pos)


def test_the_shared_part_is_the_longest_text_every_form_holds():
    assert rm._shared_part(['כהן', 'וכהן', 'הכהן']) == 'כהן'
    assert rm._shared_part(['כהנים', 'הכהנים', 'כהנת']) == 'כהנ'
    assert rm._shared_part(['אבות', 'בו']) == 'בו'
    assert rm._shared_part(['אבות', 'גג']) == ''


def test_the_fast_search_reads_a_long_text_in_windows(monkeypatch):
    # The same matches when every scan runs in windows of a few characters.
    real = rm._Scanner.__init__

    def small(self, forms, by_part=True):
        real(self, forms, by_part)
        if self.window is not None:
            self.window = 4
    monkeypatch.setattr(rm._Scanner, '__init__', small)
    assert_same(_and('#ראובן AND שמעון'), AND_TEXTS, 'regex')
    assert_same(_line('#שמעון | לוי'), LINE_TEXTS, 'regex')


# --- Which queries take the fast search -------------------------------------------------

def test_the_strategy_is_chosen_per_query():
    assert _and('ראובן AND שמעון').fast[0] == 'and'
    assert _and('#ראובן AND שמעון AND לוי').fast[0] == 'and'
    assert _line('שמעון | לוי').fast[0] == 'line'
    assert _line('|שמעון').fast[2] is True
    assert _line('שמעון|').fast[2] is False
    # Only the first group's first word is scanned: a later star keeps the fast search.
    assert _line('שמעון | לו*').fast[0] == 'line'
    # A star, flex spacing or a cased form: the pattern alone.
    assert _and('ראוב* AND שמעון').fast is None
    assert _and('ראובן AND שמעון', flex_spacing=True).fast is None
    assert _and('Reuben AND שמעון').fast is None
    assert _line('*מעון | לוי').fast is None
    assert _line('שמעון | לוי', flex_spacing=True).fast is None
    # An AND outside one document is a phrase, not a check of lookaheads.
    assert compile_components(parse_responsa_query('ראובן AND שמעון'), {'responsa_mode': True},
                              None, 0, extract_per_pair_gaps('ראובן AND שמעון')).fast is None


@pytest.mark.parametrize('query', ['ראובן AND שמעון', '#ראובן AND שמעון AND לוי',
                                   'ראובן AND (שמעון/לוי)', '%#ראובן# AND שמעון'])
def test_the_and_parts_rebuild_the_check_pattern(query):
    c = _and(query)
    _kind, term, ahead = c.fast
    lead = re.sub(r'\(\?P<rt\d+>', '(?:', term)
    rebuilt = '(?=' + lead + ')' + ''.join(r'(?=[\s\S]*' + a + ')' for a in ahead) + term
    assert rebuilt == c.check_pattern


# --- The same match, from every position ------------------------------------------------

def _signature(c, m):
    if m is None:
        return None
    return m.span(), tuple(m.span(name) for name, _s, _e in c.groups)


def _run(runtime, fn):
    if runtime == 're':
        with isolated_matching(native=True):
            return fn()
    return fn()


def _successive(c, rx, text, endpos=None):
    out = []
    m = rx.search(text, 0, endpos)
    while m is not None and len(out) < 50:
        out.append(_signature(c, m))
        m = rx.search(text, m.start() + 1, endpos)
    return out


def assert_same(c, texts, runtime, positions=True):
    fast, slow = c.compile_check(), c.compile_check(fast=False)
    assert fast._fast is not None
    for text in texts:
        def both(pos, endpos):
            # The row's match, and the check pattern's own match before accept.
            return ((_signature(c, fast.search(text, pos, endpos)),
                     _signature(c, fast._check_search(text, pos, endpos))),
                    (_signature(c, slow.search(text, pos, endpos)),
                     _signature(c, slow._check_search(text, pos, endpos))))
        assert _run(runtime, lambda: _successive(c, fast, text)) == \
            _run(runtime, lambda: _successive(c, slow, text)), text
        for pos in range(len(text) + 1):
            got, want = _run(runtime, lambda: both(pos, None))
            assert got == want, (text, pos)
        if not positions:
            continue
        ends = [-2, 0, max(0, len(text) - 3), len(text) // 2, len(text), len(text) + 5, None]
        for endpos in ends:
            for pos in range(-1, len(text) + 2):
                got, want = _run(runtime, lambda: both(pos, endpos))
                assert got == want, (text, pos, endpos)


G = 'ו""""'          # glued through more quotes than the lenient start reads

LINE_TEXTS = [
    'שמעון\nלוי',
    'א שמעון ב\nלוי ג',
    'שמעון שמעון\nלוי\nשמעון\nלוי',
    f'שמעון {G}שמעון\nלוי',
    f'{G}שמעון\nלוי\nשמעון\nלוי',
    '\n\n  \nשמעון\nלוי',
    'א\n \n\t\nשמעון\nלוי\n',
    'ושמעון\nלוי\nשמ"עון\nלוי',
    'שִׁמְעוֹן\nלֵוִי',
    'ש\u0345מעון\nלוי',
    'שמעון\r\nלוי\u2028שמעון\nלוי',
    'שמעון\nא\nלוי\nשמעון\nא\nב\nלוי',
    'לוי\nשמעון',
    'אב""""אבא\nלוי',
    '',
    'שמעון',
]


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('query', ['שמעון | לוי', '|שמעון', 'שמעון|', '|שמעון | לוי|',
                                   'שמעון [|1] לוי', '#שמעון | לוי', 'שמעון | לו*', '|שמעון לוי',
                                   'אבא | לוי'])
def test_a_line_query_finds_the_same_match(query, runtime):
    assert_same(_line(query), LINE_TEXTS, runtime)


AND_TEXTS = [
    'ראובן שמעון',
    'שמעון ראובן',
    'ראובן אמר לשמעון ושמעון אמר לראובן',
    f'ראובן שמעון אמר {G}שמעון',
    f'{G}ראובן שמעון ראובן',
    'ראובני שמעוני ראובן',
    'ראובן\nלוי\nשמעון\nלוי',
    'רְאוּבֵן שִׁמְעוֹן לֵוִי',
    'ר"אובן שמ\'עון',
    'ראובן ראובן ראובן שמעון',
    'שמעון',
    '',
    'לוי שמעון ראובן לוי',
    # A prefixed form read over the glue (ו""""ראובן scans as וראובן).
    f'שמעון לוי {G}ראובן',
    f'ראובן לוי {G}שמעון',
    f'{G}ראובן {G}שמעון לוי',
    # A form that overlaps itself through the inserter: אב""""א is scanned first, and the
    # אבא inside it is the lookahead's place.
    'לוי אב""""אבא',
    'אבא לוי אב""""אבא',
]


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('query', ['ראובן AND שמעון', '#ראובן AND שמעון', 'ראובן AND #שמעון',
                                   'ראובן AND שמעון AND לוי', 'ראובן AND (שמעון/לוי)', 'ראובן AND ראובן',
                                   'אבא AND לוי'])
def test_an_and_query_finds_the_same_match(query, runtime):
    assert_same(_and(query), AND_TEXTS, runtime)


TOKENS = ['ראובן', 'שמעון', 'לוי', 'ושמעון', 'הלוי', 'ראובני', 'שמ"עון', 'שִׁמְעוֹן', 'לֵוִי',
          'ר\u0345אובן', 'א', 'בית', G, '""', "'", '‘', '[', ']', '-', '.', ',', 'x', '\u0399']
SEPS = [' ', ' ', ' ', '\n', '\n', '\n\n', ' \n', '\n \n', '\t', '', '\r\n', '\u2028']


def _texts(seed, n):
    rnd = random.Random(seed)
    out = []
    for _ in range(n):
        parts = []
        for _ in range(rnd.randint(0, 14)):
            parts.append(rnd.choice(TOKENS))
            parts.append(rnd.choice(SEPS))
        out.append(''.join(parts))
    return out


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('query', ['שמעון | לוי', '|שמעון', 'לוי|', '|שמעון | לוי|',
                                   'ראובן [|1] לוי', '#שמעון | ראובן'])
def test_a_line_query_finds_the_same_match_on_random_text(query, runtime):
    assert_same(_line(query), _texts(zlib.crc32(query.encode('utf-8')), 150), runtime, positions=False)
    assert_same(_line(query), _texts(7, 15), runtime)


@pytest.mark.parametrize('runtime', RUNTIMES)
@pytest.mark.parametrize('query', ['ראובן AND שמעון', '#שמעון AND לוי', 'ראובן AND שמעון AND לוי'])
def test_an_and_query_finds_the_same_match_on_random_text(query, runtime):
    assert_same(_and(query), _texts(zlib.crc32(query.encode('utf-8')), 150), runtime, positions=False)
    assert_same(_and(query), _texts(11, 15), runtime)


@pytest.mark.parametrize('runtime', RUNTIMES)
def test_a_text_searched_in_turn_keeps_its_own_places(runtime):
    # The places found in one text are kept for its next search only.
    c = _and('ראובן AND שמעון')
    fast, slow = c.compile_check(), c.compile_check(fast=False)
    texts = ['ראובן שמעון', 'שמעון לוי', 'לוי ראובן שמעון', 'ראובן שמעון']
    for text in texts + texts[::-1]:
        assert _signature(c, _run(runtime, lambda: fast.search(text))) == \
            _signature(c, _run(runtime, lambda: slow.search(text)))


def test_an_and_match_answers_as_a_match():
    c = _and('ראובן AND שמעון')
    text = 'שמעון אמר לראובן ראובן שמעון אמר'
    m = c.compile_check().search(text)
    ref = c.compile_check(fast=False).search(text)
    assert (m.span(), m.start(), m.end(), m.group(), m[0]) == \
        (ref.span(), ref.start(), ref.end(), ref.group(), ref[0])
    for name in ('ra0', 'ra1', 'rt0', 'rt1'):
        assert (m.span(name), m.group(name), m[name]) == (ref.span(name), ref.group(name), ref[name])
    assert m.group('ra0', 'rt1') == ref.group('ra0', 'rt1')
    assert m.groupdict() == ref.groupdict()
    assert (m.string, m.pos, m.endpos) == (ref.string, ref.pos, ref.endpos)


# --- Through the engine: the same rows --------------------------------------------------

PAGES = {
    "990401": [("p1", "ראובן אמר\nשלום לך"), ("p2", "ושמעון ענה\nלוי שם"), ("p3", "סוף")],
    "990402": [("q1", "שמעון ראובן"), ("q2", "שלום\nלוי")],
    "990403": [("r1", f"{G}ראובן\nשמעון"), ("r2", "ראובן\n\n שלום")],
    "990404": [("t1", "אין כאן"), ("t2", "כלום\nשלום")],
}


@pytest.fixture(scope="module")
def eng(tmp_path_factory):
    pytest.importorskip("tantivy")
    from tests.responsa_fixture import build_main, make_engine, release
    root = tmp_path_factory.mktemp("responsa_fast")
    build_main(root, PAGES)
    e = make_engine(root)
    yield e
    release(e)


@pytest.mark.parametrize('query', ['ראובן AND שמעון', 'ראובן AND לוי AND שלום', '|שלום',
                                   'שלום|', 'ראובן | שלום', '|לוי', 'שלום [|1] לוי'])
def test_the_engine_returns_the_same_rows(eng, query, monkeypatch):
    def rows():
        return json.dumps(eng.execute_search(query, "literal", 0, responsa_options={"responsa_mode": True},
                                             corpus_scope="genizah"),
                          sort_keys=True, ensure_ascii=False, default=str)

    fast_rows = rows()
    original = CompiledResponsa.compile_check
    monkeypatch.setattr(CompiledResponsa, 'compile_check',
                        lambda self, fast=True: original(self, fast=False))
    assert rows() == fast_rows
    assert json.loads(fast_rows), query
