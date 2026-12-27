# -*- coding: utf-8 -*-
"""The Fragment Puzzle's "Extend the lines" (``web/components/puzzle_line_guides.py``): which way each line goes
on, which page a fragment's image is of, what the canvas's script is told, and nothing while it is off."""
from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.api as api
from shared.genizah_translations import TRANSLATIONS
from shared import puzzle_line_guides as shared_guides
from shared.line_measure import Block, Line, Page
from shared.word_positions_service import PageLines
from tests.test_puzzle_true_size import using_language
from web.components import puzzle_line_guides as guides

SYS_ID = '990001112220205171'


def _line(n, points, block=0, tall=0.04):
    return Line(tuple(points), tall, points[-1][0] - points[0][0], block, n)


def _column(left, right, block=0, lines=5, slope=0.0, down=0.0):
    middle = (left + right) / 2
    return [_line(n + 1, [(x, 0.1 + down + n * 0.08 + slope * (x - left)) for x in (left, (left + middle) / 2, middle, (middle + right) / 2, right)], block)
            for n in range(lines)]


def _page(*lines):
    return Page(tuple(lines), (Block(len(lines), 0.08, 0.5, 0.4),) * (1 + max(line.block for line in lines)))


# --- which way a line goes on ---------------------------------------------------------------

@pytest.mark.parametrize('slope', [0.0, 0.05, -0.12])
def test_a_line_goes_on_as_it_is_written(slope):
    for one in shared_guides.guides(_page(*_column(0.2, 0.8, slope=slope))):
        long = (1 + slope ** 2) ** 0.5
        assert one['r'] == pytest.approx([1 / long, slope / long], abs=2e-4)
        assert one['l'] == pytest.approx([-1 / long, -slope / long], abs=2e-4)
        assert one['t'] == 0.04


def test_a_line_read_askew_goes_on_with_its_neighbours():
    lines = _column(0.2, 0.8)
    lines[2] = _line(3, [(0.2, 0.26), (0.4, 0.26), (0.6, 0.27), (0.8, 0.33)])
    assert shared_guides.guides(_page(*lines))[2]['r'] == pytest.approx([1, 0], abs=2e-3)


def test_a_bent_line_goes_on_at_each_end_as_it_runs_there():
    lines = [_line(n + 1, [(0.2, 0.1 + n * 0.08), (0.4, 0.1 + n * 0.08), (0.5, 0.1 + n * 0.08), (0.6, 0.11 + n * 0.08), (0.8, 0.13 + n * 0.08)])
             for n in range(5)]
    said = shared_guides.guides(_page(*lines))[2]
    assert abs(said['l'][1]) < 0.005
    assert said['r'][1] == pytest.approx(0.1, abs=0.01)


def test_a_photograph_lying_on_its_side():
    lines = [_line(n + 1, [(0.9 - n * 0.08, y) for y in (0.2, 0.4, 0.6, 0.8)]) for n in range(4)]
    for one in shared_guides.guides(_page(*lines)):
        assert (one['l'], one['r']) == ([pytest.approx(0, abs=1e-3), -1], [pytest.approx(0, abs=1e-3), 1])


def test_an_addition_between_the_lines_is_not_one_of_them():
    added = _line(0, [(0.4, 0.13), (0.5, 0.13)])
    assert len(shared_guides.guides(_page(*_column(0.2, 0.8), added))) == 5


@pytest.mark.parametrize('down', [0.0, 0.035])
def test_between_two_columns_no_line_goes_on(down):
    right, left = _column(0.55, 0.9), _column(0.1, 0.45, block=1, lines=7, down=down)
    said = shared_guides.guides(_page(*right, *left))
    assert all(one['l'] is None and one['r'] for one in said[:5])
    assert all(one['l'] for one in said[5:])
    # Under the shorter column nothing stands in the way.
    assert [one['r'] is None for one in said[5:]] == [True] * 5 + [False] * 2


def test_nothing_of_a_page_without_lines():
    assert shared_guides.guides(Page()) == []


# --- the answer -----------------------------------------------------------------------------

class _Service:
    def __init__(self, provider='nli'):
        self.asked, self.provider = [], provider

    def is_available(self):
        return True

    def lines(self, sys_id, ie, p_num):
        self.asked.append((sys_id, ie, p_num))
        return [PageLines(one, 0.8, _page(*_column(0.2, 0.8))) for one in ('cambridge', self.provider)]


@pytest.fixture
def service(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    one = _Service()
    monkeypatch.setattr(guides, 'get_word_positions_service', lambda: one)
    return one


def _ask(fl_id='', provider='', page=0, images=(), ids=('FL9', 'FL10', '11'), pages=2):
    return guides.answer(SYS_ID, fl_id, provider, page, fl_ids_of=lambda _: list(ids), images_of=lambda _: list(images),
                         pages_of=lambda _: pages)


def _volumes(monkeypatch, *volumes):
    import genizah_core
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda _: [
        {'ie_id': ie, 'suffix': n, 'page_count': 3 * pages, 'transcription_pages': pages} for ie, n, pages in volumes])


def test_nlis_image_by_its_place_in_the_first_volumes_list(service, monkeypatch):
    said = _ask('11')
    assert service.asked == [(SYS_ID, None, 3)]
    assert said['aspect'] == 0.8 and len(said['lines']) == 5
    assert set(said['lines'][0]) == {'p', 't', 'l', 'r'}


def test_another_librarys_by_its_place_as_browse_shows_it(service):
    service.provider = 'jts'
    assert len(_ask(provider='jts', page=1, images=[{'url': 'a'}, {'url': 'b'}])['lines']) == 5
    assert service.asked == [(SYS_ID, None, 2)]


def test_of_several_volumes_nlis_first_only(service, monkeypatch):
    _volumes(monkeypatch, ('IE8', 2, 37), ('IE7', 1, 3))
    assert _ask('11', pages=40)['lines']                 # the pages counted are those of all the volumes
    assert _ask(provider='cambridge', images=[{}, {}]) == {'lines': []}
    assert service.asked == [(SYS_ID, 'IE7', 3)]
    _volumes(monkeypatch, ('IE8', 2, 37), ('IE7', 1, 4))     # the first volume's list lacks an image
    assert _ask('11', pages=41) == {'lines': []}


def test_no_lines_where_the_list_lacks_images(service):
    assert _ask('11', pages=3)['lines']
    assert _ask('11', pages=4) == _ask(provider='jts', images=[{}], pages=2) == {'lines': []}


def test_no_lines_where_the_page_or_the_image_is_not_the_one(service):
    nothing = {'lines': []}
    assert _ask('99') == _ask('') == nothing
    assert _ask(provider='jts', page=2, images=[{}, {}]) == _ask(provider='jts', page=-1, images=[{}]) == nothing
    assert service.asked == []
    assert _ask(provider='manchester', images=[{}, {}]) == nothing       # lines of another provider's image only


def test_what_may_yet_be_known_is_asked_again(service, monkeypatch):
    assert _ask(provider='jts') == _ask('11', ids=()) == {'lines': [], 'again': True}      # the list did not come
    monkeypatch.setattr(service, 'lines', lambda *_: 1 / 0)
    assert _ask('11') == {'lines': [], 'again': True}


def test_the_route_names_the_image_as_the_sizes_route_does(monkeypatch):
    asked = []
    monkeypatch.setattr(guides, 'answer', lambda *args, **how: asked.append((args, set(how))) or {'lines': []})
    app = FastAPI()
    api.init_api_routes(app_override=app)
    client = TestClient(app)
    assert client.get(f'/api/puzzle_lines/{SYS_ID}?fl_id=11').json() == {'lines': []}
    client.get(f'/api/puzzle_lines/{SYS_ID}?provider=jts&page=2')
    assert asked == [((SYS_ID, '11', '', 0), {'fl_ids_of', 'images_of', 'pages_of'}), ((SYS_ID, '', 'jts', 2), {'fl_ids_of', 'images_of', 'pages_of'})]


@pytest.mark.parametrize('off', ['IMAGE_SCALE_ENABLED', 'WORD_POSITIONS_ENABLED', 'the file'])
def test_without_either_switch_or_the_file_there_is_nothing(service, monkeypatch, off):
    if off == 'the file':
        monkeypatch.setattr(service, 'is_available', lambda: False)
    else:
        monkeypatch.setenv(off, '0')
    assert guides.body_html() == ''
    assert _ask('11') == {'lines': []}
    assert service.asked == []


# --- the texts ------------------------------------------------------------------------------

def test_the_texts_are_in_both_languages_and_promise_nothing(service):
    said = {}
    for language in ('en', 'he'):
        with using_language(language):
            said[language] = dict(re.findall(r'data-(\w+)="([^"]*)"', guides.note_html()))
    assert said['en'] == guides._WORDS
    assert said['he'] == {name: TRANSLATIONS[text] for name, text in guides._WORDS.items()}
    source = Path(guides.__file__).read_text(encoding='utf-8')
    for text in [*guides._WORDS.values(), *re.findall(r'''tr\((['"])(.+?)\1\)''', source)]:
        text = text if isinstance(text, str) else text[1]
        assert text in TRANSLATIONS
        assert not re.search(r'\b(join|match|fit|score|evidence|prove)', text, re.I)


def test_the_scripts_geometry():
    node = shutil.which('node')
    if not node:
        pytest.skip('Node is not installed')
    done = subprocess.run([node, str(Path(__file__).parent / 'js' / 'puzzle_line_guides_check.js')], capture_output=True, text=True,
                          encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr
