# -*- coding: utf-8 -*-
"""A puzzle's fragment data is checked when it is read and encoded when it is drawn.

A published puzzle is written by its author, so every field of its fragments arrives as
the author wrote it. ``shared/puzzle_model.py::fragment_from_dict`` checks each field when a
published or saved puzzle is read (a fragment that fails is dropped); ``web/puzzle_js.py``
builds the calls the Puzzle page sends to its canvas, with every value encoded.
"""
from __future__ import annotations

import ast
import json
import math
import os
import re
from urllib.parse import parse_qs, urlparse

import pytest

from shared.puzzle_model import PuzzleDocument, PuzzleFragment, fragment_from_dict, fragments_from_dicts
from shared.puzzle_publish_service import document_from_published_detail, openable_published_document
from web.puzzle_js import (
    add_fragment_js, apply_crop_js, fragment_fl_id_js, navigate_folio_js, open_browse_js,
    puzzle_ext_image_url, puzzle_image_url, reload_fragment_js, select_fragment_js,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SYS = '990012345670205171'
QUOTE = '"); alert(1); ("'
TAG = '</script><img src=x onerror=alert(1)>'


def _good(**over):
    frag = {'sys_id': SYS, 'folio_label': '1r', 'fl_id': 'FL12345', 'shelfmark': 'T-S 1.1',
            'x': 10, 'y': 20, 'rotation': 0, 'scale': 1, 'flip_h': False, 'flip_v': False}
    frag.update(over)
    return frag


def _detail(*fragments):
    return {'id': 'pub-1', 'title': 'T', 'notes': '', 'is_published': True,
            'fragments_json': {'fragments': list(fragments), 'join_type': 'physical'}}


def _call_args(js, name='window.puzzleCanvas.addFragment'):
    """The arguments of ``name(...)`` in ``js``, read as JSON: this only succeeds when the
    whole argument list is literals (strings, numbers, true/false, objects), nothing else."""
    assert js.startswith(name + '(') and js.endswith(')'), js
    return json.loads('[' + js[len(name) + 1:-1] + ']')


# --- the trust boundary -----------------------------------------------------------------

@pytest.mark.parametrize('field,value', [
    ('sys_id', SYS + QUOTE),
    ('sys_id', '12345'),
    ('sys_id', ''),
    ('fl_id', 'FL1' + QUOTE),
    ('external_provider', 'oxford' + QUOTE),
    ('x', '1); alert(1); (1'),
    ('x', float('nan')),
    ('y', float('inf')),
    ('scale', 0),
    ('rotation', 1e9),
    ('crop_top', -5),
    ('crop_left', 1.5),
    ('flip_h', 'yes'),
    ('flip_v', [1]),
    ('page_index', -2),
    ('folio_label', {'a': 1}),
    ('shelfmark', 'x' * 10000),
])
def test_a_published_fragment_with_a_bad_field_is_dropped(field, value):
    doc = document_from_published_detail(_detail(_good(**{field: value}), _good(folio_label='2v')))
    assert [f.folio_label for f in doc.fragments] == ['2v']


def test_a_published_puzzle_with_no_valid_fragment_is_not_opened():
    assert openable_published_document(_detail(_good(sys_id=QUOTE), _good(x='bad'))) is None
    assert openable_published_document(_detail()) is None
    assert openable_published_document({**_detail(_good()), 'is_published': False}) is None
    assert openable_published_document(None) is None
    doc = openable_published_document(_detail(_good()))
    assert doc is not None and doc.id == 'pub-1' and len(doc.fragments) == 1


def test_fields_are_coerced_to_their_types():
    frag = fragment_from_dict(_good(x='12.5', y=3, rotation='90', scale='2', flip_h='true',
                                    flip_v=0, crop_top='4', page_index='3', processed=1,
                                    bg_removal_threshold='150', unknown_key='kept out'))
    assert (frag.x, frag.y, frag.rotation, frag.scale) == (12.5, 3.0, 90.0, 2.0)
    assert frag.flip_h is True and frag.flip_v is False and frag.processed is True
    assert frag.crop_top == 4 and isinstance(frag.crop_top, int)
    assert frag.page_index == 3 and frag.bg_removal_threshold == 150.0
    assert not hasattr(frag, 'unknown_key')


def test_missing_and_null_fields_take_the_defaults():
    frag = fragment_from_dict({'sys_id': SYS, 'folio_label': '1r', 'fl_id': None, 'x': None})
    assert frag == PuzzleFragment(sys_id=SYS, folio_label='1r', fl_id='')


def test_an_image_url_off_the_library_hosts_is_dropped_not_the_fragment():
    off = fragment_from_dict(_good(fl_id='', external_provider='manchester',
                                   image_url='javascript:alert(1)'))
    assert off.image_url == '' and off.external_provider == 'manchester'
    on = fragment_from_dict(_good(fl_id='', external_provider='manchester',
                                  image_url='https://luna.manchester.ac.uk/iiif/x'))
    assert on.image_url == 'https://luna.manchester.ac.uk/iiif/x'


def test_a_local_my_library_fragment_still_loads():
    """The model is shared with the desktop, whose puzzles may hold My Library (97) records."""
    assert fragment_from_dict(_good(sys_id='970012345601234567')).sys_id == '970012345601234567'


def test_fragments_that_are_not_a_list_load_none():
    assert fragments_from_dicts('{"sys_id": 1}') == []
    assert fragments_from_dicts(None) == []
    assert fragments_from_dicts([None, 3, 'x', _good()]) == [fragment_from_dict(_good())]


def test_saved_json_is_checked_the_same_way():
    raw = json.dumps({'id': 'd', 'title': 't', 'future_field': 1,
                      'fragments': [_good(sys_id=QUOTE), _good(folio_label='2v')]})
    doc = PuzzleDocument.from_json(raw)
    assert [f.folio_label for f in doc.fragments] == ['2v']


def test_a_saved_document_row_is_checked_for_types_and_numbers(tmp_path):
    """A puzzle saved in joins.db by either app: identifiers are taken as written (the
    desktop's may be My Library or test ids), but types and numbers are checked."""
    from shared.puzzle_service import PuzzleService
    svc = PuzzleService(db_path=str(tmp_path / 'joins.db'))
    doc = PuzzleDocument(title='d', fragments=[
        PuzzleFragment(sys_id=SYS, folio_label='1r', fl_id='FL1'),
        PuzzleFragment(sys_id='990001', folio_label='2r', fl_id='aFL2'),
        PuzzleFragment(sys_id=SYS, folio_label='2v', fl_id='FL2', x=float('nan')),
        PuzzleFragment(sys_id=SYS, folio_label='3r', fl_id='FL3', y='1); alert(1); (1')])
    svc.save_document(doc)
    assert [f.folio_label for f in svc.load_document(doc.id).fragments] == ['1r', '2r']


def test_without_the_id_checks_the_identifiers_are_kept_as_written():
    frag = fragment_from_dict(_good(sys_id='S1', fl_id='FL-1', external_provider='x'), check_ids=False)
    assert (frag.sys_id, frag.fl_id, frag.external_provider) == ('S1', 'FL-1', 'x')
    with pytest.raises(ValueError):
        fragment_from_dict(_good(sys_id=''), check_ids=False)
    with pytest.raises(ValueError):
        fragment_from_dict(_good(x='nan'), check_ids=False)


# --- the encoded calls -------------------------------------------------------------------

def test_a_folio_label_payload_stays_a_string_literal():
    """folio_label is free text (it names a page), so it passes the checks and must be inert."""
    frag = document_from_published_detail(_detail(_good(folio_label=QUOTE + TAG))).fragments[0]
    key = f"{frag.sys_id},{frag.folio_label}"
    url = puzzle_image_url(frag.fl_id, 30.0, True, False)
    js = add_fragment_js(key, url, frag.x, frag.y, frag.rotation, frag.scale, frag.flip_h, frag.flip_v,
                         {'fl_id': frag.fl_id, 'sys_id': frag.sys_id, 'label': frag.folio_label},
                         pos_origin=True)
    args = _call_args(js)
    assert args[0] == key and args[1] == url
    assert args[2:8] == [10.0, 20.0, 0.0, 1.0, False, False]
    assert args[8]['label'] == QUOTE + TAG and args[9] is True


@pytest.mark.parametrize('bad', ['1); alert(1); (1', float('nan'), float('inf'), None, [1], {'a': 1}])
def test_numbers_are_numbers_whatever_they_were(bad):
    args = _call_args(add_fragment_js('k', '/u', bad, bad, bad, bad, bad, bad, {}))
    assert all(isinstance(a, float) and math.isfinite(a) for a in args[2:6])
    assert args[5] == 1.0      # scale falls back to 1, never 0
    assert all(isinstance(a, bool) for a in args[6:8])


def test_the_optional_trailing_arguments():
    assert len(_call_args(add_fragment_js('k', '/u', 0, 0, 0, 1, 0, 0, {}))) == 9
    assert _call_args(add_fragment_js('k', '/u', 0, 0, 0, 1, 0, 0, {}, pos_origin=True))[9:] == [True]
    assert _call_args(add_fragment_js('k', '/u', 0, 0, 0, 1, 0, 0, {},
                                      pos_origin=False, center_origin=True))[9:] == [False, True]


def test_image_addresses_quote_their_parameters():
    url = puzzle_ext_image_url(SYS + '&provider=x', 2, 'oxford" + alert(1) + "', 150.0, False, '&cv=7')
    q = parse_qs(urlparse(url).query)
    assert q['sys_id'] == [SYS + '&provider=x'] and q['provider'] == ['oxford" + alert(1) + "']
    assert q['page'] == ['2'] and q['processed'] == ['false'] and q['cv'] == ['7']
    assert '"' not in url and ' ' not in url
    nli = puzzle_image_url('FL1"><b>', 'nan', 'false', 1)
    q = parse_qs(urlparse(nli).query)
    assert q['fl_id'] == ['FL1"><b>'] and q['threshold'] == ['30.0']
    assert q['processed'] == ['false'] and q['is_cul'] == ['true'] and '"' not in nli


def test_the_unchanged_addresses_for_ordinary_values():
    """The image routes and their caches see the same addresses as before."""
    assert (puzzle_image_url('FL123', 150.0, True, True)
            == '/api/puzzle_image?fl_id=FL123&threshold=150.0&size=800&processed=true&is_cul=true')
    assert (puzzle_ext_image_url(SYS, 0, 'cambridge', 150.0, True, '&cv=3')
            == f'/api/puzzle_ext_image?sys_id={SYS}&page=0&provider=cambridge&threshold=150.0'
               '&size=800&processed=true&cv=3')


def test_the_other_calls_encode_their_values():
    assert _call_args(reload_fragment_js(QUOTE, '/u', {'a': QUOTE}),
                      'window.puzzleCanvas._reloadFragment') == [QUOTE, '/u', {'a': QUOTE}]
    assert f'c.fragments[{json.dumps(QUOTE)}]' in select_fragment_js(QUOTE)
    assert navigate_folio_js(QUOTE, '-1') == f'window.puzzleCanvas.navigateFolio({json.dumps(QUOTE)}, -1)'
    assert fragment_fl_id_js(QUOTE).count(f'fragments[{json.dumps(QUOTE)}]') == 3
    browse = open_browse_js(QUOTE)
    target = json.loads(re.match(r'window\.open\((".*?(?<!\\)"), "_blank"\)$', browse).group(1))
    assert parse_qs(urlparse(target).query)['sys_id'] == [QUOTE]
    crop = apply_crop_js(QUOTE, {'cropX': '1; alert(1)', 'cropY': 2, 'crop_right': None,
                                 'crop_bottom': float('nan'), 'x': 'x', 'y': 5})
    assert f'fragments[{json.dumps(QUOTE)}]' in crop
    assert 'alert' not in crop.replace(json.dumps(QUOTE), '')
    assert 'var cropX = 0.0;' in crop and 'var cropY = 2;' in crop and 'var centerY = 5 + obj.height / by / 2;' in crop


# --- the page uses the builders ---------------------------------------------------------

def test_the_puzzle_page_builds_no_canvas_call_from_an_f_string():
    """Each canvas call that carries fragment data goes through web/puzzle_js.py."""
    path = os.path.join(REPO, 'web', 'pages', 'puzzle.py')
    with open(path, encoding='utf-8') as fh:
        tree = ast.parse(fh.read())
    bad = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.JoinedStr):
            continue
        text = ''.join(v.value for v in node.values if isinstance(v, ast.Constant) and isinstance(v.value, str))
        if any(tok in text for tok in ('addFragment(', '_reloadFragment(', 'navigateFolio(', 'window.open(',
                                       'c.fragments[',
                                       'puzzleCanvas.fragments[', '/api/puzzle_image?', '/api/puzzle_ext_image?')):
            bad.append(node.lineno)
    assert not bad, f'web/pages/puzzle.py builds a canvas call or image address by hand at lines {bad}'


# --- a Katz Center (Penn) fragment keeps its image address ------------------------------

def _katz_url():
    """The address ``shared/nli_crossref_service.py::katz_canvases`` writes for a Penn scan."""
    import inspect
    from shared import nli_crossref_service
    source = inspect.getsource(nli_crossref_service.katz_canvases)
    prefix = re.search(r"'url': f'(https://[^{']+)\{asset\}'", source).group(1)
    return prefix + '733395f6-6ebe-4f1d-b32b-60180b41a1c9'


def test_a_published_katz_fragment_keeps_its_image_url():
    """The desktop draws a fragment with no NLI image id from its stored image_url, so a
    published Katz fragment (fl_id '') must keep the Penn address it was saved with."""
    url = _katz_url()
    doc = document_from_published_detail(_detail(_good(fl_id='', external_provider='katz', image_url=url,
                                                       page_index=1)))
    assert [(f.fl_id, f.image_url, f.external_provider) for f in doc.fragments] == [('', url, 'katz')]


@pytest.mark.parametrize('url', [
    'https://iiif-images.library.upenn.edu.example.org/iiif/3/x',
    'https://digitalcollections.library.upenn.edu/items/x',
    'https://upenn.edu/x',
    'https://evil-iiif-images.library.upenn.edu/x',
])
def test_only_the_penn_image_host_itself_is_added(url):
    from shared.puzzle_image_service import is_allowed_image_url
    assert is_allowed_image_url(url) is False


def test_canonical_request_url_follows_a_backslash_past_a_naive_urlparse_read():
    """A plain ``urlparse(url).hostname`` reads ``nli.org.il`` here; requests, via urllib3,
    actually connects to ``evil.example`` -- a backslash before the ``@`` is parsed
    differently by the two (this exact URL is still refused either way, since a raw
    ``urlparse`` also reports a (bogus) username present; the point is that the *reason*
    matters, so every host check goes through ``canonical_request_url``, never a raw
    ``urlparse(url)``, in case a future case disagrees without tripping that other check)."""
    from shared.puzzle_image_service import canonical_request_url, is_allowed_image_url
    url = 'http://evil.example\\@nli.org.il/x.jpg'
    assert urlparse(url).hostname == 'nli.org.il'                    # a naive read's host
    assert canonical_request_url(url).hostname == 'evil.example'     # where requests actually connects
    assert is_allowed_image_url(url) is False


@pytest.mark.parametrize('url', [
    'ftp://example.org:invalid/x',    # a port requests leaves un-rejected, that int() cannot read
    'ftp://[broken/x',                # an unterminated IPv6-literal host
])
def test_a_malformed_url_is_refused_not_raised(url):
    """``urlparse``'s ``hostname``/``port`` are lazy properties: reading either after
    ``canonical_request_url`` already returned must not raise past it."""
    from shared.puzzle_image_service import canonical_request_url, is_allowed_image_url
    assert canonical_request_url(url) is None
    assert is_allowed_image_url(url) is False


# --- a number too large for a float -----------------------------------------------------

# Ids, not field names: the conftest reserves the keyword "scale" for its large-corpus tests.
@pytest.mark.parametrize('field', ['x', 'y', 'rotation', 'scale', 'bg_removal_threshold', 'crop_top', 'page_index'],
                         ids=['x', 'y', 'rotation', 'zoom', 'threshold', 'crop', 'page'])
def test_a_number_too_large_for_a_float_drops_only_its_fragment(field):
    """A JSON integer beyond a float's range is refused like any out-of-range number: the
    fragment is dropped and its siblings kept, on the web's open and the desktop's fork."""
    detail = _detail(_good(**{field: 10 ** 400}), _good(folio_label='2v'))
    opened = openable_published_document(detail)
    assert [f.folio_label for f in opened.fragments] == ['2v']
    forked = document_from_published_detail(detail, new_id='fork-1', title_prefix='Fork of: ')
    assert [f.folio_label for f in forked.fragments] == ['2v'] and forked.id == 'fork-1'
    with pytest.raises(ValueError):
        fragment_from_dict(_good(**{field: 10 ** 400}), check_ids=False)


def test_the_encoder_writes_a_number_too_large_for_a_float_as_the_default():
    args = _call_args(add_fragment_js('k', '/u', 10 ** 400, -(10 ** 400), 10 ** 20, 10 ** 400, 0, 0, {}))
    assert args[2:6] == [0.0, 0.0, 10 ** 20, 1.0]
