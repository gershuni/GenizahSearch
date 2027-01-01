# -*- coding: utf-8 -*-
"""Browse with no manuscript open says where to start.

It used to show one line and three shelfmarks in an empty page. Now, under the box: what to type
with three shelfmarks to click, then Recently Viewed (a signed-in reader's list, or what this
browser opened), the largest libraries of the shelf tree (a click opens Pick from the shelf there)
and a random fragment with three examples (web/pages/browse_start.py). A guest's recent manuscripts
are kept in the browser alone (``remember_guest_view``), recorded where Browse opens a manuscript.

With a manuscript open, Recently Viewed is behind a clock beside Pick from the shelf, and Start over
(the card's line, the ⋮ menu on a phone, the path line's first link) closes the manuscript and the
Reading Desk and shows the start page.
"""
from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation

from shared.search_mode_examples import SHELFMARK_EXAMPLES
from tests.test_browse_image_first_draw import supabase_offline  # noqa: F401  (a fixture)
from web.pages import browse_start as bs
from web.translations import tr

SYS_A, SYS_B, SYS_C = '990051225190205171', '990051243550205171', '990052433970205171'
_paths = itertools.count()


def _node(nid, manuscripts, *, private=False, sort_key=0):
    return SimpleNamespace(id=nid, manuscripts=manuscripts, private=private, sort_key=sort_key,
                           name_en=f'Library {nid}', name_he=f'ספרייה {nid}', short=nid)


class _Tree:
    def __init__(self, nodes):
        self.nodes = nodes
        self.reads = 0

    def children(self, node_id=None):
        assert node_id is None
        self.reads += 1
        return list(self.nodes)


# --- the pieces ------------------------------------------------------------------------------------


def test_the_shelfmarks_are_all_different_and_the_lead_is_the_search_boxs_own():
    shown = list(bs.LEAD_SHELFMARKS) + [s for s, _ in bs.TITLED_EXAMPLES]
    assert len(shown) == len(set(shown)) == 6
    assert set(bs.LEAD_SHELFMARKS) <= set(SHELFMARK_EXAMPLES)


def test_the_browser_keeps_only_corpus_sys_ids():
    js = bs.remember_js(SYS_A)
    assert js and f'"{SYS_A}"' in js and bs.GUEST_RECENT_KEY in js and 'slice(0,12)' in js
    for bad in ('', None, '97000000001', "99'+alert(1)+'", '1234'):
        assert bs.remember_js(bad) is None, bad
    assert bs.guest_sys_ids([SYS_A, 'x', SYS_B, SYS_A, 7, None]) == [SYS_A, SYS_B]
    assert bs.guest_sys_ids('not a list') == []


def test_remember_guest_view_sends_the_script_and_never_raises():
    sent = []
    bs.remember_guest_view(SimpleNamespace(run_javascript=sent.append), SYS_A)
    assert sent == [bs.remember_js(SYS_A)]
    bs.remember_guest_view(SimpleNamespace(run_javascript=sent.append), 'nope')
    bs.remember_guest_view(None, SYS_A)

    def _closed(_js):
        raise RuntimeError('closed')
    bs.remember_guest_view(SimpleNamespace(run_javascript=_closed), SYS_A)
    assert len(sent) == 1


@pytest.mark.parametrize('title, hebrew, line', [
    ('פיוט;תפילה וברכות. ; Liturgy and Brakhot ; תפילה וברכות', True, 'תפילה וברכות'),
    ('פיוט;תפילה וברכות. ; Liturgy and Brakhot ; תפילה וברכות', False, 'Liturgy and Brakhot'),
    ('מכתבים. ; מכתבים: יוסף בן יעקב בן יהבוי', True, 'מכתבים: יוסף בן יעקב בן יהבוי'),
    ('מכתבים. ; מכתבים: יוסף בן יעקב בן יהבוי', False, 'מכתבים: יוסף בן יעקב בן יהבוי'),
    ('פיוטים.', True, 'פיוטים'),
    ('', True, ''),
    (None, False, ''),
])
def test_a_catalogue_title_gives_its_most_specific_part_in_the_readers_language(title, hebrew, line):
    assert bs.catalogue_line(title, hebrew) == line


def test_the_largest_public_libraries_first_read_once():
    bs._libraries_cache.clear()
    tree = _Tree([_node('a', 10), _node('b', 500), _node('c', 90), _node('p', 9999, private=True),
                  _node('z', 0), _node('d', 90, sort_key=-1)])
    assert [n.id for n in bs.largest_libraries(tree, 3)] == ['b', 'd', 'c']
    assert [n.id for n in bs.largest_libraries(tree)] == ['b', 'd', 'c', 'a']
    assert tree.reads == 1
    assert bs.largest_libraries(None) == []


# --- the page ---------------------------------------------------------------------------------------


def _starts(**over):
    calls = {'shelfmark': [], 'sys_id': [], 'shelf_at': [], 'random': 0}

    async def open_shelfmark(s):
        calls['shelfmark'].append(s)

    async def open_sys_id(s):
        calls['sys_id'].append(s)

    def random_fragment():
        calls['random'] += 1

    async def guest_recent():
        return [SYS_B, 'junk', SYS_A, SYS_B]

    async def recent_items():
        return [{'sys_id': SYS_C, 'shelfmark': 'kept'}]

    described = {SYS_A: ('T-S 8J6.1', 'מעשה בית דין', 'CUL'), SYS_B: ('T-S 13J2.5', 'שובר', 'CUL'),
                 SYS_C: ('Or.1080 7.5', 'פיוט', 'CUL')}
    fields = dict(open_shelfmark=open_shelfmark, open_sys_id=open_sys_id, random_fragment=random_fragment,
                  describe=lambda sid: described.get(sid, ('', '', '')), recent_items=recent_items,
                  guest_recent=guest_recent, shelf_tree=_Tree([_node(f'lib:{i}', 100 * i) for i in range(1, 10)]),
                  open_shelf_at=calls['shelf_at'].append)
    fields.update(over)
    return bs.BrowseStarts(**fields), calls


def _draw(starts, act=None, draw=None, open_menus=0):
    """Draw the start page (or ``draw()``) on a page of its own; its elements once the recent list
    came. ``open_menus``: how many times every menu is opened (and closed between) first. ``act``:
    given those elements, the ones to click, in order (each clicked on the page's loop)."""
    prepare_simulation()
    bs._libraries_cache.clear()
    seen = {}

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_browse_start_{next(_paths)}')) as client:
            (draw or (lambda: bs.render_browse_start(starts, 'view_list')))()
        await asyncio.sleep(0.2)
        seen['before'] = list(client.elements.values())
        for n in range(open_menus):
            for menu in [e for e in client.elements.values() if isinstance(e, ui.menu)]:
                with client:
                    if n:
                        menu.value = False
                    menu.value = True
            await asyncio.sleep(0.2)
        seen['client'] = client
        seen['elements'] = list(client.elements.values())
        seen['texts'] = [getattr(e, 'text', '') for e in seen['elements']]
        for element in (act(seen['elements']) if act else []):
            with client:
                for listener in list(element._event_listeners.values()):
                    if listener.type == 'click':
                        out = listener.handler(SimpleNamespace(args={}, sender=element, client=client))
                        if asyncio.iscoroutine(out):
                            await out
            await asyncio.sleep(0.05)

    asyncio.run(_run())
    return seen


def _testid(elements, testid):
    return [e for e in elements if str(e._props.get('data-testid', '')).strip('"') == testid]


def _row_texts(row):
    return [getattr(e, 'text', '') for e in row.descendants() if getattr(e, 'text', '')]


def test_a_guest_sees_what_this_browser_opened_and_clicks_through():
    starts, calls = _starts(signed_in=False)
    seen = _draw(starts, act=lambda els: _testid(els, 'browse-start-recent')[1:2])
    assert bs.LEAD in seen['texts'] or any('מספר מדף' in t for t in seen['texts'])
    recent = _testid(seen['elements'], 'browse-start-recent')
    assert [_row_texts(r)[0] for r in recent] == ['T-S 13J2.5', 'T-S 8J6.1'], [_row_texts(r) for r in recent]
    assert 'שובר' in _row_texts(recent[0])
    assert calls['sys_id'] == [SYS_A]
    # a guest has no My Lists to go to
    assert not [e for e in seen['elements'] if isinstance(e, ui.link)]


def test_a_shelfmark_standing_in_for_a_missing_title_is_not_written_twice():
    named = {SYS_A: ('T-S Boxes: T-S K25.240', 'T-S Boxes: T-S K25.240', 'CUL'), SYS_B: ('T-S 13J2.5', 'שובר', 'CUL')}
    seen = _draw(_starts(signed_in=False, describe=lambda sid: named[sid])[0])
    assert [_row_texts(r) for r in _testid(seen['elements'], 'browse-start-recent')] == [
        ['T-S 13J2.5', 'CUL', 'שובר', 'שובר'],   # the last is its tooltip, the whole title
        ['T-S Boxes: T-S K25.240', 'CUL']]


def test_a_signed_in_reader_sees_recently_viewed_and_the_whole_list():
    starts, _calls = _starts(signed_in=True)
    seen = _draw(starts)
    recent = _testid(seen['elements'], 'browse-start-recent')
    assert [_row_texts(r)[0] for r in recent] == ['Or.1080 7.5']
    links = [e for e in seen['elements'] if isinstance(e, ui.link)]
    assert len(links) == 1 and links[0].props['href'] == '/lists'


def test_nothing_yet_says_where_they_will_be():
    async def none():
        return []
    starts, _calls = _starts(signed_in=False, guest_recent=none)
    seen = _draw(starts)
    assert not _testid(seen['elements'], 'browse-start-recent')
    assert any(t in (bs.RECENT_NONE, 'כתבי היד שתפתחו יופיעו כאן.') for t in seen['texts']), seen['texts']


def test_a_browser_that_does_not_answer_is_nothing_yet():
    async def broken():
        raise TimeoutError
    starts, _calls = _starts(signed_in=False, guest_recent=broken)
    seen = _draw(starts)
    assert not _testid(seen['elements'], 'browse-start-recent')
    assert not [e for e in seen['elements'] if isinstance(e, ui.spinner)]


def test_the_libraries_open_pick_from_the_shelf_there():
    starts, calls = _starts()
    seen = _draw(starts, act=lambda els: _testid(els, 'browse-start-library')[:1] + [
        e for e in els if isinstance(e, ui.button) and 'browse-start-more' in e.classes])
    rows = _testid(seen['elements'], 'browse-start-library')
    assert len(rows) == bs.COLLECTIONS_SHOWN == 7
    assert _row_texts(rows[0])[-1] == '900'
    assert calls['shelf_at'] == ['lib:9', None]


def test_no_shelf_tree_no_collections():
    starts, _calls = _starts(shelf_tree=None)
    seen = _draw(starts)
    assert not _testid(seen['elements'], 'browse-start-library')
    starts, _calls = _starts(open_shelf_at=None)
    assert not _testid(_draw(starts)['elements'], 'browse-start-library')


def test_the_shelfmarks_and_the_examples_open_their_manuscript():
    starts, calls = _starts()
    seen = _draw(starts, act=lambda els: (
        _testid(els, 'browse-start-try')[2:3] + _testid(els, 'browse-start-example')[:1]
        + [e for e in els if isinstance(e, ui.button) and 'browse-start-random' in e.classes]))
    tries = _testid(seen['elements'], 'browse-start-try')
    assert [b.text for b in tries] == list(bs.LEAD_SHELFMARKS)
    examples = _testid(seen['elements'], 'browse-start-example')
    assert [_row_texts(r)[0] for r in examples] == [s for s, _ in bs.TITLED_EXAMPLES]
    assert calls['shelfmark'] == [bs.LEAD_SHELFMARKS[2], 'T-S 8J6.1']
    [button] = [e for e in seen['elements'] if isinstance(e, ui.button) and 'browse-start-random' in e.classes]
    assert button.props['icon'] == 'o_casino'
    assert calls['random'] == 1


def test_the_clock_lists_the_recent_manuscripts_but_the_one_open_read_at_each_opening():
    asked = []

    async def guest_recent():
        asked.append(1)
        return [SYS_B, 'junk', SYS_A, SYS_C, SYS_B]
    starts, calls = _starts(signed_in=False, guest_recent=guest_recent)
    seen = _draw(starts, draw=lambda: bs.recent_button(starts, skip=lambda: SYS_B), open_menus=2,
                 act=lambda els: _testid(els, 'browse-start-recent')[1:2])
    assert not _testid(seen['before'], 'browse-start-recent')      # nothing read before it opens
    recent = _testid(seen['elements'], 'browse-start-recent')
    assert [_row_texts(r)[0] for r in recent] == ['T-S 8J6.1', 'Or.1080 7.5']   # T-S 13J2.5 is open
    assert calls['sys_id'] == [SYS_C]
    assert len(asked) == 2
    clock = _testid(seen['elements'], 'browse-recent-open')
    assert len(clock) == 1 and clock[0].props['icon'] == 'history'


def test_the_clock_shows_eight():
    async def many():
        return [f'99{n:016d}' for n in range(12)]
    starts, _calls = _starts(signed_in=False, guest_recent=many,
                             describe=lambda sid: (f'T-S {sid[-2:]}', '', 'CUL'))
    seen = _draw(starts, draw=lambda: bs.recent_button(starts), open_menus=1)
    assert len(_testid(seen['elements'], 'browse-start-recent')) == bs.RECENT_MENU_SHOWN == 8


def test_start_over_says_what_it_closes():
    pressed = []
    seen = _draw(None, draw=lambda: bs.start_over_button(lambda: pressed.append(1)),
                 act=lambda els: _testid(els, 'browse-start-over'))
    button = _testid(seen['elements'], 'browse-start-over')[0]
    assert button.text == tr(bs.START_OVER) and button.props['icon'] == 'restart_alt'
    tips = [e.text for e in seen['elements'] if isinstance(e, ui.tooltip)]
    assert tips == [tr(bs.START_OVER_TIP)]
    assert pressed == [1]


def test_the_cards_line_has_the_clock_and_start_over_when_given():
    from web.pages import browse_toolbars as toolbars

    async def go(_q):
        return None
    starts, _calls = _starts()
    seen = _draw(starts, draw=lambda: toolbars.card_goto(go, None, recent=lambda: bs.recent_button(starts),
                                                         start_over=lambda: None))
    assert len(_testid(seen['elements'], 'browse-recent-open')) == 1
    assert len(_testid(seen['elements'], 'browse-start-over')) == 1
    seen = _draw(starts, draw=lambda: toolbars.card_goto(go, None))
    assert not _testid(seen['elements'], 'browse-recent-open') and not _testid(seen['elements'], 'browse-start-over')


def test_the_path_line_begins_with_the_pages_name_which_starts_over():
    from web.pages import browse_toolbars as toolbars
    pressed = []
    on_shelf = {'crumbs': [('lib:1', 'Cambridge'), ('vol:2', 'T-S 12')], 'position': None}
    seen = _draw(None, draw=lambda: toolbars.card_foot(on_shelf, None, lambda _n: None,
                                                       start_over=lambda _e=None: pressed.append(1)),
                 act=lambda els: _testid(els, 'shelf-place-start'))
    links = [e for e in seen['elements'] if isinstance(e, ui.link)]
    assert [link.text for link in links] == [tr('Browse by Shelfmark'), 'Cambridge', 'T-S 12']
    assert pressed == [1]
    seen = _draw(None, draw=lambda: toolbars.card_foot(on_shelf, None, lambda _n: None))
    assert [e.text for e in seen['elements'] if isinstance(e, ui.link)] == ['Cambridge', 'T-S 12']
    assert not _testid(seen['elements'], 'shelf-place-number')


def test_the_path_line_ends_with_the_whole_shelfmark():
    # "New York, JTS > MS - 142 of 146" read as a number cut short: MS is the collection's name
    from shared.shelfmark_tree_view import Position
    from web.pages import browse_toolbars as toolbars
    leaf = SimpleNamespace(label='MS 9690', shelfmark='Ms. 9690')
    on_shelf = {'crumbs': [('lib:1', 'JTS'), ('col:2', 'MS')], 'position': Position(142, 146), 'leaf': leaf}
    seen = _draw(None, draw=lambda: toolbars.card_foot(on_shelf, None, lambda _n: None))
    said = [e.text for e in seen['elements'] if isinstance(e, ui.label) or isinstance(e, ui.link)]
    assert said == ['JTS', toolbars.CRUMB_SEP, 'MS', toolbars.CRUMB_SEP, 'MS 9690']
    assert [e.text for e in _testid(seen['elements'], 'shelf-place-number')] == ['MS 9690']
    # the place among the shelf's manuscripts is between previous and next, beside the shelfmark
    on_shelf |= {'prev': None, 'next': leaf}
    seen = _draw(None, draw=lambda: toolbars.card_pager(on_shelf, lambda _step: None))
    assert [e.text for e in seen['elements'] if isinstance(e, ui.tooltip)] == [
        tr('At the start of the shelf'), tr('Next on the shelf: {shelfmark}').format(shelfmark='Ms. 9690')]
    assert [e.text for e in _testid(seen['elements'], 'shelf-place-position')] == [tr('{index} of {total}').format(index=142, total=146)]
    for nowhere in (None, {**on_shelf, 'position': None}):
        assert not _testid(_draw(None, draw=lambda: toolbars.card_pager(nowhere, lambda _step: None))['elements'], 'shelf-place-position')


@pytest.mark.parametrize('label, codes, heading, repeated', [
    ('T-S A24.32', ['CUL'], 'Ms. T-S A 24.32', ['repeats-library', 'repeats-number']),
    ('Sassoon 222', ['Sassoon'], 'Ms. 9690', []),            # at a former owner's place, both are said
    ('ENA 2538', ['CUL'], 'Ms. 2538', ['repeats-library']),
    ('29', [], 'Ms. 129', []), ('', [], 'Ms. 129', [])])
def test_only_what_the_heading_says_too_is_marked_as_repeated(label, codes, heading, repeated):
    from web.pages import browse_toolbars as toolbars
    on_shelf = {'crumbs': [('lib:1', 'A library')], 'position': None, 'codes': codes,
                'leaf': SimpleNamespace(label=label, shelfmark='')}
    seen = _draw(None, draw=lambda: toolbars.card_foot(on_shelf, None, lambda _n: None, heading=heading, library_code='CUL'))
    [path] = _testid(seen['elements'], 'shelf-place')
    assert [c for c in path.classes if c.startswith('repeats-')] == repeated


def test_every_string_is_translated():
    from shared.genizah_translations import TRANSLATIONS as he
    for key in (bs.LEAD, bs.FOR_EXAMPLE, bs.OR_SYSTEM_NUMBER, bs.RECENT, bs.RECENT_NONE, bs.RECENT_ALL,
                bs.COLLECTIONS, bs.COLLECTIONS_ALL, bs.UNSURE, bs.RANDOM, bs.EXAMPLES, bs.START_OVER,
                bs.START_OVER_TIP, 'Browse by Shelfmark',
                *(note for _s, note in bs.TITLED_EXAMPLES)):
        assert he.get(key), key
    assert he[bs.LEAD].startswith('הזינו')


# --- the Browse page ------------------------------------------------------------------------------


def _browse_page(monkeypatch, initial_sys_id=None, act=None, record_only=False, signed_in=False, address=None,
                 transcribed=()):
    """Open /browse (on ``initial_sys_id``, or with nothing open); the start page's marks, the
    elements, the sys_ids recorded for a guest and the background tasks started. ``act``: given the
    elements, the ones to click. ``record_only``: the manuscript has no transcription, shown from its
    record alone. ``signed_in``: a signed-in reader's. ``address``: more of the page's address.
    ``transcribed``: the images that have a transcription, when not all do; the index answers another
    with the one before it, or with the first."""
    from tests.test_browse_image_first_draw import _Meta
    from web.services import BrowsePage
    from web.state import state as app_state
    import shared.nli_crossref_service as ncs
    import web.pages.browse as browse

    def page(p):
        return BrowsePage(uid=f'u{p}', p_num=p, text='שלום', full_header='hdr', total_pages=2,
                          current_idx=p, sys_id=SYS_A, shelfmark='T-S 8J6.1', library_code='CUL',
                          attribution='National Library of Israel')

    class _Service:
        is_ready = True

        def get_browse_page(self, sys_id, p_num=1, direction=0, volume_ie=None, **_kwargs):
            asked = p_num or 1
            if transcribed:
                asked = max((p for p in transcribed if p <= asked), default=min(transcribed))
            return None if record_only else page(asked)

        def get_metadata_only_browse_page(self, sys_id, p_num=None):
            return page(1)

        def get_browse_page_by_fl(self, fl_id, sys_id=None):
            return page(1)

        def __getattr__(self, _name):
            return lambda *a, **k: None

    async def _no_phase_b(*_args, **_kwargs):
        return None

    remembered = []
    monkeypatch.setattr(browse, 'get_service', lambda: _Service())
    monkeypatch.setattr(app_state, 'meta_mgr', _Meta({}))
    monkeypatch.setattr(browse, '_load_enrichment_fn', _no_phase_b)
    monkeypatch.setattr(browse, 'remember_guest_view', lambda _client, sid: remembered.append(sid))
    if signed_in:
        monkeypatch.setattr(browse.GlobalAuthState, 'is_logged_in', staticmethod(lambda: True))
        monkeypatch.setattr(browse.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'reader-1'))
    started = []
    _create = browse.background_tasks.create

    def _counting(coro, *a, name='', **k):
        started.append(name)
        if name == 'browse-recents':          # the account's write itself is not this test's
            coro.close()
            return None
        return _create(coro, *a, name=name, **k)
    monkeypatch.setattr(browse.background_tasks, 'create', _counting)
    monkeypatch.setattr(ncs, 'resolve_cambridge_canvas_for_page', lambda *a, **k: {'degraded': True})
    monkeypatch.setattr('shared.nli_circuit_breaker.is_open', lambda: False)
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()
    seen = {}

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_browse_start_page_{next(_paths)}')) as client:
            browse.create_browse_page(initial_sys_id=initial_sys_id, **(address or {}))
        await asyncio.sleep(1.0)
        elements = list(client.elements.values())
        seen['elements'] = elements
        seen['marks'] = {m for e in elements for m in getattr(e, '_markers', [])}
        seen['texts'] = [getattr(e, 'text', '') for e in elements]
        seen['started'] = started
        for element in (act(elements) if act else []):
            with client:
                for listener in list(element._event_listeners.values()):
                    if listener.type == 'click':
                        out = listener.handler(SimpleNamespace(args={}, sender=element, client=client))
                        if asyncio.iscoroutine(out):
                            await out
        if act:
            await asyncio.sleep(0.1)  # an async click handler runs as a task of its own

    asyncio.run(_run())
    return seen, remembered


@pytest.mark.usefixtures('supabase_offline')
def test_browse_with_nothing_open_draws_the_start_page(monkeypatch):
    seen, remembered = _browse_page(monkeypatch)
    assert {'browse-start', 'browse-start-recent-panel', 'browse-start-unsure'} <= seen['marks'], seen['marks']
    assert 'T-S AS 145.295' not in seen['texts']     # the old prompt's examples
    assert remembered == []


@pytest.mark.usefixtures('supabase_offline')
def test_a_guest_opening_a_manuscript_is_remembered_in_the_browser(monkeypatch):
    seen, remembered = _browse_page(monkeypatch, initial_sys_id=SYS_A)
    assert 'browse-start' not in seen['marks']
    assert remembered == [SYS_A]


@pytest.mark.usefixtures('supabase_offline')
def test_a_manuscript_open_has_the_clock_and_start_over_which_forgets_the_place(monkeypatch):
    import web.pages.browse as browse
    done = []
    monkeypatch.setattr(browse, 'clear_browse_snapshot', lambda **kw: done.append(('cleared', kw)))
    monkeypatch.setattr(ui.navigate, 'to', lambda target, *a, **k: done.append(('to', target)))
    seen, _remembered = _browse_page(monkeypatch, initial_sys_id=SYS_A,
                                     act=lambda els: _testid(els, 'browse-start-over'))
    els = seen['elements']
    assert len(_testid(els, 'browse-recent-open')) == 2          # the card's line, and the lookup's (a phone's)
    assert len(_testid(els, 'browse-start-over')) == 1           # the card's line
    assert len(_testid(els, 'browse-menu-start-over')) == 1      # a phone's ⋮
    assert done == [('cleared', {}), ('to', '/browse')]


@pytest.mark.usefixtures('supabase_offline')
def test_a_manuscript_shown_from_its_record_alone_is_in_recently_viewed_too(monkeypatch):
    seen, remembered = _browse_page(monkeypatch, initial_sys_id=SYS_A, record_only=True)
    assert 'browse-start' not in seen['marks']
    assert remembered == [SYS_A]
    seen, remembered = _browse_page(monkeypatch, initial_sys_id=SYS_A, record_only=True, signed_in=True)
    assert remembered == [] and 'browse-recents' in seen['started'], seen['started']


@pytest.mark.usefixtures('supabase_offline')
@pytest.mark.parametrize('outcome', ['kept', 'failed'])
def test_start_over_keeps_an_unwritten_correction_first_and_stays_if_it_cannot(monkeypatch, outcome):
    import web.pages.browse as browse
    from web.pages import browse_correction_edit
    held = SimpleNamespace(page=SimpleNamespace(key=lambda: ('k',)))
    done = []

    async def keep(kept, **_kw):
        done.append(('keep', kept))
        return outcome, ('offline' if outcome == 'failed' else {})
    monkeypatch.setattr(browse_correction_edit, 'edits_to_keep', lambda _state: [] if done else [held])
    monkeypatch.setattr(browse_correction_edit, 'keep_draft', keep)
    monkeypatch.setattr(browse, 'clear_browse_snapshot', lambda **kw: done.append(('cleared', kw)))
    monkeypatch.setattr(ui.navigate, 'to', lambda target, *a, **k: done.append(('to', target)))
    monkeypatch.setattr(browse.ui, 'notify', lambda text, **k: done.append(('notify', text)))
    _browse_page(monkeypatch, initial_sys_id=SYS_A, act=lambda els: _testid(els, 'browse-start-over'))
    if outcome == 'kept':
        assert done == [('keep', held), ('cleared', {}), ('to', '/browse')], done
    else:
        assert done == [('keep', held), ('notify', 'offline')], done      # the reader stays, with the edit
