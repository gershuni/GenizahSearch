# -*- coding: utf-8 -*-
"""A saved puzzle fragment's NLI image found again after NLI renumbered its image ids (GS-318).

shared/puzzle_image_ids.py and the NLI list it reads (shared/puzzle_image_service.py::
fetch_nli_volume_canvases), then the web's export route, which composes a saved join's fragments
as sent. The desktop's call sites are in tests/test_puzzle_image_ids_qt.py, the web page's in
tests/render_smoke/test_puzzle_image_ids_render_smoke.py.

A wrong image is worse than none: most cases here are ones where the old id must be KEPT.
NLI's lists here are the test's: no test reaches NLI (tests/conftest.py answers "not known" for
every list unless a test says otherwise).
"""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest
import requests

import shared.puzzle_image_ids as ids
import shared.puzzle_image_service as pis
from shared.puzzle_model import PuzzleFragment
from tests.test_puzzle_upload_owner_scope import puzzle_app  # noqa: F401 (the fixture)

#: The real list reader, taken before tests/conftest.py stands in for it in each test.
_REAL_NLI_CANVASES_NOW = ids._nli_canvases_now

S = '990001234560205171'
OLD = '1000001'                     # an id from before NLI renumbered its images
NOW = ['2000010', '2000011', '2000012', '2000013', '2000014', '2000015']
TWO_VOLUMES = [{'ie_id': 'IE111', 'suffix': 1}, {'ie_id': 'IE222', 'suffix': 2}]


def canvases(fl_ids=NOW, labels=None):
    """A volume's canvases now: NLI's usual labels (``Frag. 001r`` ...) unless given."""
    labels = labels or [f'Frag. {i // 2 + 1:03d}{"rv"[i % 2]}' for i in range(len(fl_ids))]
    return list(zip(fl_ids, labels))


class Lists:
    """NLI's current canvases, by (sys_id, volume suffix); a volume not given is one NLI does not
    have (``[]``, its 404). Counts every list asked for."""

    def __init__(self, lists, delay=0.0):
        self.lists = lists
        self.delay = delay
        self.asked = []
        self._lock = threading.Lock()
        self.running = 0
        self.most_at_once = 0

    def __call__(self, sys_id, suffix):
        with self._lock:
            self.asked.append((sys_id, suffix))
            self.running += 1
            self.most_at_once = max(self.most_at_once, self.running)
        try:
            if self.delay:
                time.sleep(self.delay)
            value = self.lists.get((sys_id, suffix), [])
            if isinstance(value, Exception):
                raise value
            return value
        finally:
            with self._lock:
                self.running -= 1


class Index:
    """The search index's page locators: {fl_id: page dict}."""

    def __init__(self, pages=None):
        self.pages = pages or {}
        self.asked = []

    def get_browse_page_by_fl(self, fl_id, sys_id=None):
        self.asked.append((fl_id, sys_id))
        return self.pages.get(fl_id)


@pytest.fixture(autouse=True)
def _no_registered_index(monkeypatch):
    monkeypatch.setattr(ids, '_searcher_getter', None)


def finder(lists, index=None, volumes=(), cached=(), **kwargs):
    return ids.ImageIdFinder(index, fetch_canvases=lists, volumes=lambda _s: list(volumes),
                             in_cache=lambda fl_id, _t, _p: fl_id in cached, **kwargs)


def frag(fl_id=OLD, folio_label='2r', **extra):
    return PuzzleFragment(sys_id=extra.pop('sys_id', S), folio_label=folio_label, fl_id=fl_id,
                          shelfmark='T-S 1.1', **extra)


def refreshed(lists, fragment, **kwargs):
    """The fragment's id after a refresh (and whether it changed)."""
    changed = finder(lists, **kwargs).refresh([fragment])
    return fragment.fl_id, changed == [fragment]


# ── folio labels ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize('label, index', [
    ('1r', 0), ('1v', 1), ('2r', 2), ('3v', 5), (' 4V ', 7), ('12r', 22),
    ('0r', None), ('r', None), ('1', None), ('1rv', None), ('', None), (None, None), ('2a', None),
    ('Frag. 001r', None), ('Page 3', None),
])
def test_a_web_folio_label_names_an_image_by_two_a_leaf(label, index):
    assert ids.label_index(label) == index


# ── found again, in a manuscript of one volume ───────────────────────────────

def test_an_id_nli_still_has_is_kept():
    assert refreshed(Lists({(S, 1): canvases()}), frag(fl_id=NOW[4], folio_label='1r')) == (NOW[4], False)


def test_a_web_label_finds_its_image_by_two_a_leaf():
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label='2v')) == (NOW[3], True)


def test_nlis_own_label_finds_its_canvas():
    # The desktop labels a fragment with NLI's label for its canvas.
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label='Frag. 003r')) == (NOW[4], True)


@pytest.mark.parametrize('labels, label, expected', [
    # A cover first, NLI's labels positional-looking: '1r' is canvas 1 by NLI, image 0 by the web.
    (['Cover', '1r', '1v', '2r'], '1r', OLD),
    # The same label on two canvases.
    (['Frag. 001r', 'Frag. 001r', 'Frag. 001v'], 'Frag. 001r', OLD),
    # A colour chart first: the web's '1v' is image 1, which NLI says is a recto.
    (['Color chart', 'Frag. 001r', 'Frag. 001v'], '1v', OLD),
    # ... but the web's '1r' was image 0 when it was added (the web counts from the first image).
    (['Color chart', 'Frag. 001r', 'Frag. 001v'], '1r', NOW[0]),
    # A fragment numbered as a folio of a larger manuscript: sides agree.
    (['Frag. 021r', 'Frag. 021v'], '1v', NOW[1]),
    # One image a page: NLI says no side.
    (['Page 1', 'Page 2', 'Page 3'], '2r', NOW[2]),
    # NLI's labels the web's own way, agreeing.
    (['1r', '1v', '2r', '2v'], '2r', NOW[2]),
])
def test_a_label_is_taken_only_when_nothing_contradicts_it(labels, label, expected):
    lists = Lists({(S, 1): canvases(NOW[:len(labels)], labels)})
    assert refreshed(lists, frag(folio_label=label))[0] == expected


def test_a_label_says_nothing_but_a_page_index_does():
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label='p. 5', page_index=4)) == (NOW[4], True)


@pytest.mark.parametrize('label, page_index', [('p. 5', -1), ('p. 5', True), ('9r', 2), ('p. 5', 6)])
def test_an_old_id_with_no_place_in_the_list_is_kept(label, page_index):
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label=label, page_index=page_index)) == (OLD, False)


@pytest.mark.parametrize('answer', [None, [], requests.exceptions.ConnectionError('offline')])
def test_nothing_changes_when_nli_gives_no_list(answer):
    assert refreshed(Lists({(S, 1): answer}), frag()) == (OLD, False)


# ── several volumes ──────────────────────────────────────────────────────────

def test_in_a_manuscript_of_several_volumes_an_id_the_index_lacks_is_kept_and_nli_not_asked():
    # A saved fragment does not record its volume: '2r' could be in either.
    lists = Lists({(S, 1): canvases(), (S, 2): canvases(['3000001', '3000002', '3000003'])})
    assert refreshed(lists, frag(), volumes=TWO_VOLUMES) == (OLD, False)
    assert lists.asked == []


@pytest.mark.parametrize('second_volume', [canvases(['3000001', '3000002']), None])
def test_a_manuscript_the_map_does_not_know_is_one_volume_only_when_nli_says_so(second_volume):
    # The map is empty when it cannot be read, and lacks manuscripts the index lacks: a fragment of
    # volume 2 must not be given volume 1's image. NLI having a second volume, or not saying, keeps it.
    lists = Lists({(S, 1): canvases(), (S, 2): second_volume})
    assert refreshed(lists, frag(), volumes=[]) == (OLD, False)


def test_a_volume_map_that_cannot_be_read_leaves_it_to_nli():
    def _broken(_sys_id):
        raise OSError('no volume map')
    for second_volume, expected in ((canvases(['3000001']), OLD), ([], NOW[2])):
        fragment = frag()
        found = ids.ImageIdFinder(None, fetch_canvases=Lists({(S, 1): canvases(), (S, 2): second_volume}),
                                  volumes=_broken, in_cache=lambda *_a: False)
        found.refresh([fragment])
        assert fragment.fl_id == expected


@pytest.mark.parametrize('second_volume', [canvases(['3000001', '3000002', '3000003']), None])
def test_an_index_page_whose_ie_the_map_lacks_is_kept_unless_nli_has_one_volume(second_volume):
    index = Index({OLD: {'sys_id': S, 'p_num': 2, 'volume_ie': 'IE222'}})
    lists = Lists({(S, 1): canvases(), (S, 2): second_volume})
    assert refreshed(lists, frag(), index=index, volumes=[]) == (OLD, False)


# ── through the search index's locators ─────────────────────────────────────

def test_an_index_locator_names_its_page_in_its_own_volume():
    index = Index({OLD: {'sys_id': S, 'p_num': 3, 'volume_ie': 'IE222'}})
    lists = Lists({(S, 1): canvases(), (S, 2): canvases(['3000001', '3000002', '3000003', '3000004'])})
    fragment = frag(folio_label='1r')       # an old ?add= link's label: not its page
    assert refreshed(lists, fragment, index=index, volumes=TWO_VOLUMES) == ('3000003', True)
    assert lists.asked == [(S, 2)]
    assert index.asked == [(OLD, S)]


@pytest.mark.parametrize('volume_ie', ['', 'IE999'])
def test_an_index_page_whose_volume_cannot_be_told_is_kept(volume_ie):
    index = Index({OLD: {'sys_id': S, 'p_num': 2, 'volume_ie': volume_ie}})
    lists = Lists({(S, 1): canvases(), (S, 2): canvases()})
    assert refreshed(lists, frag(), index=index, volumes=TWO_VOLUMES) == (OLD, False)
    assert lists.asked == []


@pytest.mark.parametrize('volume_ie', ['', 'IE123'])
def test_in_a_manuscript_of_one_volume_an_index_page_is_in_it(volume_ie):
    index = Index({OLD: {'sys_id': S, 'p_num': 2, 'volume_ie': volume_ie}})
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label='1r'), index=index) == (NOW[1], True)


@pytest.mark.parametrize('volume_list', [canvases(['3000001', OLD, '3000003']), canvases(['3000001']), None])
def test_an_index_locator_still_current_or_past_the_list_is_kept(volume_list):
    index = Index({OLD: {'sys_id': S, 'p_num': 2, 'volume_ie': ''}})
    assert refreshed(Lists({(S, 1): volume_list}), frag(), index=index) == (OLD, False)


def test_an_index_page_of_another_manuscript_is_not_taken():
    index = Index({OLD: {'sys_id': '990009999990205171', 'p_num': 6, 'volume_ie': ''}})
    assert refreshed(Lists({(S, 1): canvases()}), frag(folio_label='1v'), index=index) == (NOW[1], True)


# ── what is never looked at ─────────────────────────────────────────────────

def test_an_image_in_the_cache_asks_nli_nothing():
    lists = Lists({(S, 1): canvases()})
    assert refreshed(lists, frag(), cached={OLD}) == (OLD, False)
    assert lists.asked == []


@pytest.mark.parametrize('extra', [{'image_url': 'https://images.example/iiif/1/full/800,/0/default.jpg'},
                                   {'external_provider': 'cambridge'}])
def test_another_librarys_fragment_is_never_touched(extra):
    lists = Lists({(S, 1): canvases()})
    assert refreshed(lists, frag(**extra)) == (OLD, False)
    assert lists.asked == []


def test_a_fragment_without_an_id_is_skipped():
    lists = Lists({(S, 1): canvases()})
    assert finder(lists).refresh([frag(fl_id='')]) == []
    assert lists.asked == []


def test_an_id_written_with_letters_is_compared_by_its_digits():
    assert refreshed(Lists({(S, 1): canvases()}), frag(fl_id='FL' + NOW[2], folio_label='1r')) == ('FL' + NOW[2], False)


# ── NLI asked as little and as briefly as it can be ─────────────────────────

def test_each_volume_list_is_asked_once_for_a_whole_join():
    lists = Lists({(S, 1): canvases()})
    fragments = [frag(folio_label=f'{n}r') for n in (1, 2, 3)]
    finder(lists).refresh(fragments)
    assert [f.fl_id for f in fragments] == [NOW[0], NOW[2], NOW[4]]
    assert sorted(lists.asked) == [(S, 1), (S, 2)]


def test_several_manuscripts_lists_are_asked_at_once():
    others = [f'99000000000{n:04d}' for n in range(6)]
    lists = Lists({(s, 1): canvases() for s in others}, delay=0.3)
    fragments = [frag(sys_id=s, folio_label='1r') for s in others]
    started = time.monotonic()
    finder(lists, workers=3).refresh(fragments)
    assert all(f.fl_id == NOW[0] for f in fragments)
    assert lists.most_at_once == 3
    assert time.monotonic() - started < 6 * 0.3


def test_a_list_not_in_by_the_budget_keeps_its_fragments_id():
    release = threading.Event()

    def _slow(sys_id, suffix):
        release.wait(5)
        return canvases()

    fragment = frag()
    started = time.monotonic()
    try:
        found = ids.ImageIdFinder(None, fetch_canvases=_slow, volumes=lambda _s: [],
                                  in_cache=lambda *_a: False, budget_s=0.2)
        assert found.refresh([fragment]) == []
        assert time.monotonic() - started < 2.0
        assert fragment.fl_id == OLD
    finally:
        release.set()


def test_threads_sharing_a_finder_ask_no_more_lists_at_once_than_its_workers():
    # The desktop's loaders of one opened join each refresh their own fragment on one finder.
    others = [f'99000000000{n:04d}' for n in range(8)]
    lists = Lists({(s, 1): canvases() for s in others}, delay=0.2)
    shared = finder(lists, workers=4)
    fragments = [frag(sys_id=s, folio_label='1r') for s in others]
    threads = [threading.Thread(target=shared.refresh, args=([f],)) for f in fragments]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert len(lists.asked) == 16                 # each manuscript's volume 1, and whether it has a 2
    assert lists.most_at_once == 4
    assert all(f.fl_id == NOW[0] for f in fragments)


def test_a_lookup_whose_budget_ran_out_starts_nothing_later():
    # One slot, held by a list NLI is slow to give: the lookups queued behind it give up at
    # their budget, and nothing is asked once every refresh has returned.
    release = threading.Event()
    asked = []

    def _slow(sys_id, suffix):
        asked.append((sys_id, suffix))
        release.wait(5)
        return canvases()

    shared = ids.ImageIdFinder(None, fetch_canvases=_slow, volumes=lambda _s: [],
                               in_cache=lambda *_a: False, workers=1, budget_s=0.3)
    fragments = [frag(sys_id=f'99000000000{n:04d}', folio_label='1r') for n in range(4)]
    threads = [threading.Thread(target=shared.refresh, args=([f],)) for f in fragments]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(5)
        assert not any(t.is_alive() for t in threads)
        assert all(f.fl_id == OLD for f in fragments)
        before = len(asked)
    finally:
        release.set()
    time.sleep(0.5)
    assert before == 1 and len(asked) == 1, asked


def test_a_lookup_past_its_deadline_asks_nothing_even_with_a_free_slot():
    # The race behind the test above, without the timing: a pool thread that gets the slot after
    # its lookup's deadline, or after its caller stopped waiting, must not ask. Nothing is kept
    # either, so a later lookup with time left asks once.
    asked = []

    def _fetch(sys_id, suffix):
        asked.append((sys_id, suffix))
        return canvases()

    shared = ids.ImageIdFinder(None, fetch_canvases=_fetch, volumes=lambda _s: [],
                               in_cache=lambda *_a: False, workers=1, budget_s=0.3)
    assert shared.canvases_now(S, 1, deadline=time.monotonic() - 1.0) is None
    stopped = threading.Event()
    stopped.set()
    assert shared.canvases_now(S, 1, deadline=time.monotonic() + 5.0, stop=stopped) is None
    assert asked == []
    assert shared.canvases_now(S, 1, deadline=time.monotonic() + 5.0) is not None
    assert asked == [(S, 1)]


def test_one_finder_shared_by_threads_asks_each_list_once():
    lists = Lists({(S, 1): canvases()}, delay=0.2)
    shared = finder(lists)
    fragments = [frag(folio_label=f'{n}r') for n in (1, 2, 3) for _ in range(3)]
    threads = [threading.Thread(target=shared.refresh, args=([f],)) for f in fragments]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5)
    assert sorted(lists.asked) == [(S, 1), (S, 2)]
    assert {f.folio_label: f.fl_id for f in fragments} == {'1r': NOW[0], '2r': NOW[2], '3r': NOW[4]}


# ── the web's dicts, failures, the registered index ─────────────────────────

def test_the_webs_fragment_dicts_are_found_again_with_their_threshold():
    seen = []

    def in_cache(fl_id, threshold, processed):
        seen.append((fl_id, threshold, processed))
        return False

    meta = {'sys_id': S, 'folio_label': '3r', 'fl_id': OLD, 'threshold': 45, 'processed': False,
            'image_url': '', 'external_provider': '', 'page_index': -1}
    found = ids.ImageIdFinder(None, fetch_canvases=Lists({(S, 1): canvases()}), volumes=lambda _s: [],
                              in_cache=in_cache)
    assert found.refresh([meta]) == [meta]
    assert meta['fl_id'] == NOW[4]
    assert seen == [(OLD, 45.0, False)]


def test_a_lookup_that_fails_leaves_the_others_to_be_found():
    def in_cache(fl_id, _t, _p):
        if fl_id == 'boom':
            raise OSError('disk')
        return False

    first, second = frag(fl_id='boom'), frag(folio_label='1v')
    found = ids.ImageIdFinder(None, fetch_canvases=Lists({(S, 1): canvases()}), volumes=lambda _s: [],
                              in_cache=in_cache)
    assert found.refresh([first, second]) == [second]
    assert (first.fl_id, second.fl_id) == ('boom', NOW[1])


def test_refresh_fragment_ids_never_raises():
    assert ids.refresh_fragment_ids(None) == []


def test_refresh_fragment_ids_reads_the_registered_index_when_given_none(monkeypatch):
    index = Index()
    ids.use_searcher(lambda: index)
    monkeypatch.setattr(ids, '_nli_canvases_now', Lists({(S, 1): canvases()}))
    monkeypatch.setattr(ids, '_in_image_cache', lambda *_a: False)
    monkeypatch.setattr(ids, '_volumes', lambda _s: [])
    fragment = frag(folio_label='1r')
    assert ids.refresh_fragment_ids([fragment]) == [fragment]
    assert index.asked == [(OLD, S)]
    assert fragment.fl_id == NOW[0]


def test_the_desktop_window_is_held_weakly_for_its_index():
    import gc

    class Window:
        searcher = Index()
    window = Window()
    ids.use_searcher_of(window)
    assert ids._registered_searcher() is Window.searcher
    del window
    gc.collect()
    assert ids._registered_searcher() is None


def test_a_registered_index_that_fails_is_none():
    def _broken():
        raise RuntimeError('closing')
    ids.use_searcher(_broken)
    assert ids._registered_searcher() is None


def test_no_test_asks_nli_for_a_list_unless_it_says_so():
    assert ids._nli_canvases_now(S, 1) is None
    fragment = frag()
    assert ids.ImageIdFinder(None, in_cache=lambda *_a: False,
                             volumes=lambda _s: []).refresh([fragment]) == []


def test_the_list_is_asked_of_nli_itself(monkeypatch):
    asked = []
    monkeypatch.setattr(pis, 'fetch_nli_volume_canvases',
                        lambda sys_id, suffix: asked.append((sys_id, suffix)) or canvases())
    assert _REAL_NLI_CANVASES_NOW(S, 2) == canvases()
    assert asked == [(S, 2)]


def test_the_cache_is_looked_up_at_the_canvas_size_for_either_mat_and_the_browsers_own(tmp_path):
    pis.reset_puzzle_image_service()
    try:
        service = pis.get_puzzle_image_service(cache_dir=tmp_path)
        assert not ids._in_image_cache(OLD, 30.0, True)
        path = service.get_cache_path(OLD, ids.CANVAS_IMAGE_SIZE, 30.0, True, True)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'png')
        assert ids._in_image_cache(OLD, 30.0, True)
        assert not ids._in_image_cache(OLD, 45.0, True)

        own = service.get_browser_cache_path('browser:abc', NOW[0], ids.CANVAS_IMAGE_SIZE, 30.0, True, False)
        own.parent.mkdir(parents=True, exist_ok=True)
        own.write_bytes(b'png')
        assert ids._in_image_cache(NOW[0], 30.0, True, 'browser:abc')
        assert not ids._in_image_cache(NOW[0], 30.0, True, 'browser:other')
        assert not ids._in_image_cache(NOW[0], 30.0, True)
    finally:
        pis.reset_puzzle_image_service()


# ── NLI's canvases of a volume ──────────────────────────────────────────────

def _canvas(fl, label=None):
    canvas = {'images': [{'resource': {'service': {'@id': f'https://iiif.nli.org.il/IIIFv21/FL{fl}'}}}]}
    if label is not None:
        canvas['label'] = label
    return canvas


def _manifest(*canvas_list):
    return {'sequences': [{'canvases': list(canvas_list)}]}


@pytest.fixture
def nli(monkeypatch):
    """NLI's manifest server, answered by the test: ``nli.answer`` is a response or an
    exception; every GET and every breaker report is recorded."""
    state = SimpleNamespace(answer=None, gets=[], reports=[], open=False)

    def _get(url, **kwargs):
        state.gets.append((url, kwargs))
        if isinstance(state.answer, Exception):
            raise state.answer
        return state.answer

    monkeypatch.setattr(pis, 'get_with_checked_redirects', _get)
    monkeypatch.setattr(pis, '_nli_circuit_is_open', lambda: state.open)
    monkeypatch.setattr(pis, '_nli_record_success', lambda **kw: state.reports.append(('ok', kw)))
    monkeypatch.setattr(pis, '_nli_record_failure', lambda **kw: state.reports.append(('fail', kw)))
    return state


def _response(status, data=None, content=b''):
    return SimpleNamespace(status_code=status, json=lambda: data, content=content)


def test_a_volumes_canvases_are_read_in_canvas_order_with_their_labels(nli):
    nli.answer = _response(200, _manifest(_canvas('30', 'Frag. 001r'), {'images': []},
                                          _canvas('10', [{'@value': 'Frag. 001v', '@language': 'en'}]),
                                          _canvas('20')))
    assert pis.fetch_nli_volume_canvases(S, 2) == [('30', 'Frag. 001r'), ('10', 'Frag. 001v'), ('20', '')]
    url, kwargs = nli.gets[0]
    assert url.endswith(f'/DOCID/PNX_MANUSCRIPTS{S}-2/manifest')
    assert kwargs['timeout'] == (pis.NLI_CONNECT_TIMEOUT, pis.NLI_IIIF_READ_TIMEOUT)
    assert nli.reports == [('ok', {'path': 'puzzle_volume_ids'})]


def test_no_list_is_asked_while_the_breaker_is_open(nli):
    nli.open = True
    assert pis.fetch_nli_volume_canvases(S) is None
    assert nli.gets == []


def test_a_volume_nli_does_not_have_is_an_empty_list(nli):
    nli.answer = _response(404, content=b'<error><parameter>default_message</parameter></error>')
    assert pis.fetch_nli_volume_canvases(S, 2) == []
    assert nli.reports == []


@pytest.mark.parametrize('answer, report', [
    (_response(200, _manifest({'images': []})), None),
    (_response(200, {'sequences': []}), None),
    (_response(500, content=b'<error><parameter>identifier</parameter></error>'), None),
    (_response(500, content=b'Internal Server Error'), '5xx'),
    (_response(429), '429'),
    (requests.exceptions.Timeout('slow'), 'timeout'),
    (requests.exceptions.ConnectionError('down'), 'connection_error'),
])
def test_no_list_is_none_and_only_an_outage_counts_against_nli(nli, answer, report):
    nli.answer = answer
    assert pis.fetch_nli_volume_canvases(S) is None
    failures = [kw['failure_type'] for kind, kw in nli.reports if kind == 'fail']
    assert failures == ([report] if report else [])
    assert all(kw.get('path') == 'puzzle_volume_ids' for _k, kw in nli.reports)


def test_a_body_that_does_not_parse_is_none_and_not_an_outage(nli):
    def _bad():
        raise ValueError('not json')
    nli.answer = SimpleNamespace(status_code=200, json=_bad, content=b'<html>')
    assert pis.fetch_nli_volume_canvases(S) is None
    assert nli.reports == []


def test_no_manuscript_no_question(nli):
    assert pis.fetch_nli_volume_canvases('') is None
    assert nli.gets == []


# ── the export route ────────────────────────────────────────────────────────

def test_the_export_route_composes_a_saved_joins_fragment_with_its_id_now(puzzle_app, monkeypatch):  # noqa: F811
    from starlette.testclient import TestClient

    import shared.puzzle_export as pe
    import web.api as api
    app = puzzle_app[0]
    monkeypatch.setattr(api.state, 'searcher', None, raising=False)
    monkeypatch.setattr(ids, '_nli_canvases_now', Lists({(S, 1): canvases()}))
    monkeypatch.setattr(ids, '_volumes', lambda _s: [])
    composed = []

    def _compose(fragments, *_a, **_k):
        composed.append([(f.folio_label, f.fl_id) for f in fragments])
        return None

    monkeypatch.setattr(pe, 'compose_puzzle_export', _compose)
    body = {'fragments': [{'sys_id': S, 'folio_label': '2v', 'fl_id': OLD, 'shelfmark': 'T-S 1.1'},
                          {'sys_id': S, 'folio_label': '1r', 'fl_id': NOW[0], 'shelfmark': 'T-S 1.1'}]}
    TestClient(app).post('/api/puzzle_export', json=body)
    assert composed == [[('2v', NOW[3]), ('1r', NOW[0])]]
