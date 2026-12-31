# -*- coding: utf-8 -*-
"""The Fragment Puzzle at true size: what the website answers of a photograph, what it puts on the page, and
the script with the real canvas script in Node (a stand-in for Fabric). In a real browser, with Fabric
itself: tests/test_puzzle_true_size_browser.py."""
from __future__ import annotations

import ast
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from PIL import Image

import shared.puzzle_true_size
import web.api as api
from shared.genizah_translations import TRANSLATIONS
from shared.image_scale import PhotoSize
from tests.test_puzzle_canvas_js import HARNESS, _script_body
from web.components import puzzle_true_size
from web.pages import puzzle as puzzle_page
from web.translations import using_language

ROOT = Path(__file__).resolve().parents[1]
SYS_ID = '990000000010205171'
NODE = shutil.which('node')
needs_node = pytest.mark.skipif(NODE is None, reason='node is not installed')


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')


class Photographs:
    """The manuscript has four photographs, each as many centimetres wide as its place."""

    def get_folio_images(self, sys_id):
        return [{'fgp_image_number_id': str(n)} for n in (1, 2, 3, 4)] if sys_id == SYS_ID else []


@pytest.fixture
def photographs(monkeypatch):
    import shared.nli_crossref_service as crossref
    monkeypatch.setattr(crossref, 'get_nli_crossref_service', lambda **_: Photographs())
    monkeypatch.setattr(shared.puzzle_true_size, 'page_photo_size',
                        lambda sys_id, page, count, **_: PhotoSize(10.0 * page, 20.0 * page))


IDS = ['FL11', 'FL22', 'FL33', 'FL44']


def _ask(fl_id='', provider='', page=0, ids=IDS, images=({}, {}, {}, {}), sys_id=SYS_ID):
    return puzzle_true_size.answer(sys_id, fl_id, provider, page, fl_ids_of=lambda _: ids, images_of=lambda _: images)


# --- the answer ---------------------------------------------------------------------------

def test_the_size_is_of_the_photograph_at_the_images_place(photographs):
    assert _ask('33') == {'size': {'w': 30.0, 'h': 60.0}}
    assert _ask(provider='jts', page=1) == {'size': {'w': 20.0, 'h': 40.0}}


@pytest.mark.parametrize('ask', [
    dict(fl_id='99'),                                   # not an image of the first volume's list
    dict(fl_id=''), dict(provider='jts', page=4), dict(provider='jts', page=-1),
    dict(fl_id='11', ids=IDS[:3]),                      # not one image to a photograph
    dict(fl_id='11', ids=IDS * 2),
    dict(provider='jts', page=0, images=[{}] * 5),
    dict(fl_id='11', sys_id='990000000020205171'),      # no photographs of it
])
def test_no_size_where_the_photograph_is_not_certain(photographs, ask):
    assert _ask(**ask) == {'size': None}


def test_an_image_of_another_leafs_place_has_no_size(photographs, monkeypatch):
    """Manchester's list is in the order of the names, leaf 10 before leaf 2; Cambridge's may begin with a cover."""
    def folios(_self, _sys_id):
        return [{'fgp_image_number_id': str(n), 'image_source_name': f'L{n}', 'folio_label': f'{n}r'} for n in (1, 2, 9, 10)]
    monkeypatch.setattr(Photographs, 'get_folio_images', folios)
    monkeypatch.setattr(Photographs, 'get_manchester_luna_id', lambda _self, name: name, raising=False)
    monkeypatch.setattr(Photographs, 'is_available', lambda _self: True, raising=False)
    by_name = [{'url': f'https://h/l{n}'} for n in (1, 10, 2, 9)]
    sizes = [_ask(provider='manchester', page=page, images=by_name)['size'] for page in range(4)]
    assert sizes == [{'w': 10.0, 'h': 20.0}, None, None, None]
    covered = [{'folio_num': leaf, 'folio_side': 'r'} for leaf in (None, 1, 2, 9)]
    assert [_ask(provider='cambridge', page=page, images=covered)['size'] for page in range(4)] == [None] * 4


def test_no_size_from_another_librarys_list_of_several_volumes(photographs, monkeypatch):
    import genizah_core
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id', lambda _: [{'suffix': 1}, {'suffix': 2}])
    assert _ask(provider='manchester') == {'size': None}


def test_a_list_that_did_not_come_is_asked_for_again(photographs, monkeypatch):
    assert _ask('11', ids=[]) == {'size': None, 'again': True}
    monkeypatch.setattr(shared.puzzle_true_size, 'page_photo_size', lambda *_a, **_k: 1 / 0)
    assert _ask('11') == {'size': None, 'again': True}


def test_the_route_asks_with_the_websites_own_lists(monkeypatch):
    asked = []
    monkeypatch.setattr(puzzle_true_size, 'answer', lambda *args, **lists: asked.append((args, lists)) or {'size': None})
    app = FastAPI()
    api.init_api_routes(app_override=app)
    client = TestClient(app)
    assert client.get(f'/api/puzzle_photo_size/{SYS_ID}?fl_id=11').json() == {'size': None}
    client.get(f'/api/puzzle_photo_size/{SYS_ID}?provider=jts&page=2')
    assert [args for args, _ in asked] == [(SYS_ID, '11', '', 0), (SYS_ID, '', 'jts', 2)]
    assert {name: fn.__name__ for name, fn in asked[0][1].items()} == \
        {'fl_ids_of': 'fetch_fl_ids_from_nli', 'images_of': '_ensure_images_ext'}


def test_while_it_is_off_nothing_is_read_and_nothing_is_on_the_page(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')

    def never(_):
        raise AssertionError('read while off')
    assert puzzle_true_size.answer(SYS_ID, '11', '', 0, fl_ids_of=never, images_of=never) == {'size': None}
    assert puzzle_true_size.body_html() == ''


# --- the page -----------------------------------------------------------------------------

def test_the_words_are_in_both_languages():
    found = {}
    for language in ('en', 'he'):
        with using_language(language):
            found[language] = json.loads(re.search(r'puzzleTrueSizeWords = (\{.*\});', puzzle_true_size.body_html()).group(1))
    assert found['en'].keys() == found['he'].keys()
    for name, text in found['he'].items():
        assert text == TRANSLATIONS[found['en'][name]]
        assert not re.search('[A-Za-z]', text.replace('{length}', '').replace('{n}', '').replace('FGP', '')), text


def test_every_call_into_the_script_is_skipped_without_it():
    calls = [line for line in puzzle_page.PUZZLE_CANVAS_JS.splitlines() if 'trueSize' in line]
    assert len(calls) == 3
    assert all(re.match(r'\s*if \((self|this)\.trueSize\) ', line) for line in calls), calls


def test_what_arrives_from_another_page_is_new_and_what_was_saved_is_not():
    """The script lays only new fragments at the canvas's scale: those sent with the scale 1 and no place
    of their own. The Joins Lab, Browse, the Reading Desk, a list and the shelf come through
    ``_add_fragment_by_sys_id`` and ``auto_add``; a saved puzzle and the tab's canvas have their places."""
    tree = ast.parse(Path(puzzle_page.__file__).read_text(encoding='utf-8'))
    sent = {}
    for function in ast.walk(tree):
        if isinstance(function, ast.AsyncFunctionDef):
            for call in ast.walk(function):
                if isinstance(call, ast.Call) and getattr(call.func, 'id', '') == 'add_fragment_js':
                    scale = call.args[5]
                    sent[call.lineno] = (function.name, isinstance(scale, ast.Constant) and scale.value == 1.0,
                                         sorted(kw.arg for kw in call.keywords))
    assert sorted(sent.values()) == [
        ('_add_fragment_by_sys_id', True, []), ('_restore_tab_canvas', False, ['center_origin', 'pos_origin']),
        ('auto_add', True, []), ('load_document', False, ['pos_origin'])]


# --- the picture the website draws itself --------------------------------------------------

INK = (48, 48, 48, 255)


def _bar(picture, below):
    """The longest run of ink under the puzzle, in pixels."""
    return max(len(run) for y in range(below, picture.height) for run in
               re.findall('1+', ''.join('1' if picture.getpixel((x, y)) == INK else '0' for x in range(picture.width))))


def test_the_bar_on_the_picture_is_as_long_as_it_says():
    # 1.44 canvas pixels to a millimetre are 5.4 of the file's, at 3000 for the canvas's 800
    puzzle = Image.new('RGBA', (1500, 900), (255, 0, 0, 255))
    drawn = puzzle_true_size.add_scale_bar(puzzle, {'per_mm': 1.44, 'mixed': False})
    assert drawn.crop((0, 0, 1500, 900)).tobytes() == puzzle.tobytes()
    assert _bar(drawn, 900) == 540                          # 10 cm, the longest within 40% of 1500
    noted = puzzle_true_size.add_scale_bar(puzzle, {'per_mm': 1.44, 'mixed': True})
    assert noted.height > drawn.height and _bar(noted, 900) == 540


@pytest.mark.parametrize('scale', [None, {}, {'per_mm': None}, {'per_mm': 0}, {'per_mm': 'x'}, {'per_mm': float('nan')}, 'x', {'per_mm': 900}])
def test_no_bar_without_a_scale(scale):
    puzzle = Image.new('RGBA', (1500, 900))
    assert puzzle_true_size.add_scale_bar(puzzle, scale) is puzzle


def test_the_two_bars_have_the_same_lengths():
    js = (ROOT / 'web/static/js/puzzle_true_size.js').read_text(encoding='utf-8')
    assert tuple(json.loads(re.search(r'LENGTHS = (\[.*?\]);', js).group(1))) == shared.puzzle_true_size.BAR_LENGTHS


# --- the script ---------------------------------------------------------------------------

@needs_node
def test_the_arithmetic():
    done = subprocess.run([NODE, str(ROOT / 'tests/js/puzzle_true_size_check.js')], capture_output=True, text=True,
                          encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr


# A recto is 800 x 1000 and a verso 800 x 800 (the harness). A's sides cover 200 x 250 and 240 x 240 mm, B's
# 100 x 125 and, its verso, a size that is not known; C's answer comes late, D's comes the second time.
SCENES = r'''
FakeImage.prototype.calcTransformMatrix = function () {
    return [this.scaleX, 0, 0, this.scaleY, this.cx, this.cy];
};
FakeImage.prototype.getBoundingRect = function () {
    const w = this.width * this.scaleX, h = this.height * this.scaleY;
    return { left: this.cx - w / 2, top: this.cy - h / 2, width: w, height: h };
};
FakeCanvas.prototype.getZoom = function () { return this.viewportTransform[0]; };
FakeCanvas.prototype.zoomToPoint = function (p, z) { this.viewportTransform = [z, 0, 0, z, 0, 0]; };
const SIZES = { A1: { w: 200, h: 250 }, A2: { w: 240, h: 240 }, B1: { w: 100, h: 125 }, D1: { w: 100, h: 125 } };
const pictures = global.fetch, sizesAsked = [];
let firstOfD = true, sizeOfC;
global.fetch = (url) => {
    const said = (value) => Promise.resolve({ ok: true, json: async () => value });
    const sys = url.split('?')[0].split('/').pop();
    if (url.startsWith('/api/puzzle_folios/')) return said([{ fl_id: sys + 'r1', label: '1r' }, { fl_id: sys + 'v2', label: '1v' }]);
    if (!url.startsWith('/api/puzzle_photo_size/')) return pictures(url);
    sizesAsked.push(url);
    if (sys === 'C') return new Promise((come) => { sizeOfC = () => come({ ok: true, json: async () => ({ size: { w: 100, h: 125 } }) }); });
    if (sys === 'D' && firstOfD) { firstOfD = false; return said({ size: null, again: true }); }
    return said({ size: SIZES[sys + url.slice(-1)] || null });
};
const later = global.setTimeout;
vm.runInThisContext(fs.readFileSync(process.argv[3], 'utf-8'));

(async () => {
    await flush();
    const out = {};
    const put = (sys, scale, saved) => pc.addFragment(sys + ',1r', '', 100, 100, 0, scale || 1, false, false,
        { fl_id: sys + 'r1', sys_id: sys }, !!saved, false);
    const wide = () => Object.fromEntries(Object.entries(pc.fragments).map(([k, o]) => [k[0], r3(o.scaleX * 800)]));
    const says = () => { const n = pc.trueSize.look(); return { perMm: n.perMm && r3(n.perMm), unknown: n.unknown.map((o) => o._fragmentKey[0]),
        off: n.off.map((o) => o._fragmentKey[0]), mixed: n.mixed, undo: n.undo }; };
    const start = () => { pc.clearAll(); waiting.length = 0; };

    // Two measured ones; then the whole puzzle turned over and back.
    put('A'); await releaseAll(); put('B'); await releaseAll();
    out.two = [wide(), says()];
    pc.flipAllPuzzle(); await releaseAll();
    out.over = [wide(), says()];
    pc.flipAllPuzzle(); await releaseAll();
    out.back = [wide(), says()];

    // Sized by hand, alone; brought back; taken back.
    pc.trueSize.open(false);
    pc.canvas.setActiveObject(pc.fragments['B,1r']); pc.setSelectedScale(0.5);
    out.byHand = [wide(), says(), pc.trueSize.forServer()];
    events.length = 0;
    pc.trueSize.restore('B,1r');
    out.brought = [wide(), says(), saves()];
    pc.trueSize.undo();
    out.takenBack = [wide(), says(), saves()];

    // The only measured one, sized by hand.
    pc.canvas.setActiveObject(pc.fragments['B,1r']); pc.removeSelected();
    pc.canvas.setActiveObject(pc.fragments['A,1r']); pc.setSelectedScale(0.5);
    out.alone = [says(), pc.trueSize.forServer()];

    // Saved at two scales: not touched, and the scale is the first one's; a new one takes it.
    start(); events.length = 0;
    put('A', 0.25, true); put('B', 0.25, true); await releaseAll();
    out.saved = [wide(), says(), saves()];
    put('D'); await releaseAll();
    out.unsure = [wide().D, says().unknown];
    pc._reloadFragment('D,1r', '', { threshold: 50 }); await releaseAll();
    out.sureNow = [wide().D, says().unknown];

    // A size that does not come in time: the picture is drawn without it, and sized when it comes.
    start();
    global.setTimeout = (fn, ms, ...rest) => later(fn, ms === 4000 ? 1 : ms, ...rest);
    put('A'); await releaseAll();
    put('C'); await releaseAll(); await new Promise((r) => later(r, 30)); await flush();
    events.length = 0;
    out.noAnswer = [wide(), says(), saves()];
    const at = pc.fragments['C,1r'].getCenterPoint();
    sizeOfC(); await flush();
    out.cameLate = [wide(), says(), saves()];
    const now = pc.fragments['C,1r'].getCenterPoint();
    out.stayed = r3(now.x - at.x) === 0 && r3(now.y - at.y) === 0;

    process.stdout.write(JSON.stringify(out) + '\n');
    process.exit(0);
})().catch((e) => { process.stderr.write(String(e && e.stack || e) + '\n'); process.exit(1); });
'''


@pytest.fixture(scope='module')
def played(tmp_path_factory):
    folder = tmp_path_factory.mktemp('puzzle_true_size')
    script, harness = folder / 'puzzle_canvas.js', folder / 'harness.js'
    script.write_text(_script_body(puzzle_page.PUZZLE_CANVAS_JS), encoding='utf-8', newline='\n')
    fakes, runs = HARNESS.split('\n(async () => {', 1)
    assert runs
    harness.write_text(fakes + SCENES, encoding='utf-8', newline='\n')
    done = subprocess.run([NODE, str(harness), str(script), str(ROOT / 'web/static/js/puzzle_true_size.js')],
                          capture_output=True, text=True, encoding='utf-8', timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


def _says(per_mm, unknown='', off='', mixed=False, undo=False):
    return {'perMm': per_mm, 'unknown': list(unknown), 'off': list(off), 'mixed': mixed, 'undo': undo}


@needs_node
def test_two_measured_fragments_are_at_one_scale_on_both_sides(played):
    assert played['two'] == [{'A': 288, 'B': 144}, _says(1.44)]
    assert played['over'] == [{'A': 345.6, 'B': 144}, _says(1.44, unknown='B', mixed=True)]
    assert played['back'] == played['two']


@needs_node
def test_one_sized_by_hand_goes_back_and_can_be_taken_back(played):
    assert played['byHand'] == [{'A': 288, 'B': 400}, _says(1.44, off='B', mixed=True), {'per_mm': 1.44, 'mixed': True}]
    assert played['brought'] == [{'A': 288, 'B': 144}, _says(1.44, undo=True), 1]
    assert played['takenBack'] == [{'A': 288, 'B': 400}, _says(1.44, off='B', mixed=True), 2]
    assert played['alone'] == [_says(None, off='A'), None]           # nothing is at the scale: no bar


@needs_node
def test_a_saved_arrangement_is_not_touched_and_gives_its_scale(played):
    assert played['saved'] == [{'A': 200, 'B': 200}, _says(1, off='B', mixed=True), 0]


@needs_node
def test_a_size_that_comes_with_the_next_picture_is_taken_then(played):
    assert played['unsure'] == [288, ['D']]
    assert played['sureNow'] == [100, []]


@needs_node
def test_a_size_that_does_not_come_in_time_does_not_hold_the_picture_and_is_taken_when_it_does(played):
    assert played['noAnswer'] == [{'A': 288, 'C': 288}, _says(1.44, unknown='C', mixed=True), 0]
    assert played['cameLate'] == [{'A': 288, 'C': 144}, _says(1.44), 1]
    assert played['stayed']


# --- "Same scale" is kept with the puzzle ---------------------------------------------------

def test_the_switch_is_saved_and_published_with_the_puzzle(tmp_path):
    from shared.puzzle_model import PuzzleDocument, PuzzleFragment
    from shared.puzzle_publish_service import document_from_published_detail
    from shared.puzzle_service import PuzzleService
    joins = PuzzleService(db_path=str(tmp_path / 'joins.db'))
    fragment = PuzzleFragment(sys_id=SYS_ID, folio_label='1r', fl_id='FL1')
    for on in (True, False):
        doc = PuzzleDocument(title='x', fragments=[fragment], same_scale=on)
        assert joins.load_document(joins.save_document(doc)).same_scale is on
        assert PuzzleDocument.from_json(doc.to_json()).same_scale is on
        assert ('same_scale' in json.loads(doc.to_json())) is on         # off: the document as it always was
        published = {'id': 'p', 'fragments_json': json.loads(doc.to_json())}
        assert document_from_published_detail(published).same_scale is on
    published['fragments_json']['same_scale'] = 'yes'                     # someone else's text
    assert document_from_published_detail(published).same_scale is False


def test_a_file_from_before_the_switch_opens_with_it_off(tmp_path):
    import sqlite3

    from shared.puzzle_service import PuzzleService
    path = tmp_path / 'joins.db'
    PuzzleService(db_path=str(path))
    with sqlite3.connect(path) as db:
        db.execute('ALTER TABLE join_documents DROP COLUMN same_scale')
        db.execute("INSERT INTO join_documents (id, title, fragments_json) VALUES ('old', 'x', '[]')")
    db.close()
    assert PuzzleService(db_path=str(path)).load_document('old').same_scale is False
