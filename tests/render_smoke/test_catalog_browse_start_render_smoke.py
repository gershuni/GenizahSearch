"""/catalog-browse: the page it opens with, the three looks of a list, the manuscripts selected, and
the window that goes through them (web/pages/catalog_start.py, catalog_rows.py, catalog_chosen.py,
catalog_window.py)."""

from __future__ import annotations

import html
import re
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import web.main as web_main  # noqa: F401  (registers /catalog-browse)
from nicegui import events
from nicegui.testing.user import User
from tests.render_smoke.test_catalog_browse_criteria_render_smoke import _patched, _run_with, _until
from tests.render_smoke.test_catalog_browse_initial_load_render_smoke import _FakeFjms, _page_text
from web.pages import catalog_browse, catalog_chosen, catalog_rows, catalog_start, catalog_window

TOTAL = catalog_browse.PAGE_SIZE + 2


class _Fjms(_FakeFjms):
    """TOTAL manuscripts, numbered; the list's page is the real slice of them."""

    def __init__(self):
        super().__init__()
        self.asked = []

    def get_browse_results(self, domain=None, author=None, work=None, offset=0, limit=50, **filters):
        if limit != 1:                    # (the start page's numbers ask for one row)
            self.asked.append({'domain': domain, 'offset': offset, **filters})
        ids = [f'99000{i:04d}' for i in range(1, TOTAL + 1)]
        return {'total': TOTAL, 'results': [
            {'sys_id': sid, 'title': f'Work of {sid}', 'domains': ['Letters', 'Bible'], 'catalogued': True, 'copy_span': '1100'}
            for sid in ids[offset:offset + limit]]}


def _one(user, marker):
    """The element, in sight or not (``user.find`` finds those in sight)."""
    return next(e for e in user._client.elements.values() if marker in e._markers)


def _tell(user, element, kind, args):
    """The browser's own event, as the script on the element sends it."""
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.type == kind:
                events.handle_event(listener.handler, events.GenericEventArguments(
                    sender=element, client=user._client, args=args))


def _shown(user):
    drawn = ''.join(e.content for e in user._client.elements.values() if 'catalog-items' in e._markers)
    return re.findall(r'<article class="cat-(?:item|tile)" data-id="(\d+)"', drawn)


@pytest.fixture(autouse=True)
def fresh():
    catalog_start._NUMBERS.clear()
    yield
    catalog_start._NUMBERS.clear()


def _run_page(address, look, fake=None, **extra):
    fake, kept = fake or _Fjms(), {}

    async def driver(user: User) -> None:
        user.went = []
        await user.open(address)
        user.navigate.to = lambda target, *a, **k: user.went.append(target)
        await look(user, fake)
    with patch.object(catalog_rows, 'safe_user_set', kept.__setitem__), \
            patch.object(catalog_rows, 'safe_user_get', lambda key, default=None: kept.get(key, default)):
        _run_with(_patched(fake, **extra), driver)
    return fake


def test_an_address_with_nothing_chosen_opens_the_start_page_and_reads_no_list():
    async def look(user, fake):
        subjects = [e for e in user.find(marker='catalog-subject').elements]
        assert len(subjects) == len(catalog_start.catalog_start.SUBJECTS)
        assert any('domain=Letters' in s.props['href'] for s in subjects)
        assert await _until(lambda: f'All {TOTAL} shelfmarks' in _page_text(user)), _page_text(user)
        assert _one(user, 'catalog-all-shelfmarks').props['href'] == '/catalog-browse?all=1'
        assert not fake.asked
        assert not _one(user, 'catalog-last-list').visible          # this browser kept none

    _run_page('/catalog-browse', look)


def test_a_filter_chosen_on_the_start_page_opens_its_list():
    async def look(user, _fake):
        user.find(marker='catalog-words').type('wedding').trigger('keydown.enter')
        assert await _until(lambda: user.went)
        assert user.went == ['/catalog-browse?text_phrase=wedding']

    _run_page('/catalog-browse', look)


def test_the_list_in_its_three_looks_with_the_ticks_kept():
    async def look(user, _fake):
        assert await _until(lambda: len(_shown(user)) == catalog_browse.PAGE_SIZE)
        first, second = _shown(user)[:2]
        box = _one(user, 'catalog-list')
        assert not _one(user, 'catalog-selection').visible
        for sid in (second, first):
            _tell(user, box, 'change', {'id': sid, 'on': True})
        bar = _one(user, 'catalog-selection')
        assert bar.visible and '2 selected' in _page_text(user)
        user.find(marker='catalog-view-gallery').click()
        assert await _until(lambda: 'class="cat-tile"' in _one(user, 'catalog-items').content)
        ticked = re.findall(r'data-id="(\d+)" checked', _one(user, 'catalog-items').content)
        assert sorted(ticked) == [first, second]
        user.find(marker='catalog-view-table').click()
        table = _one(user, 'catalog-table')
        assert [row['sys_id'] for row in table.rows[:2]] == [first, second]
        assert table.rows[0]['domain'] and table.rows[0]['identification'] == f'Work of {first}'
        _tell(user, box, 'change', {'id': first, 'on': False})
        assert '1 selected' in _page_text(user)
        user.find(marker='catalog-chosen-clear').click()
        assert await _until(lambda: not bar.visible)

    _run_page('/catalog-browse?domain=Letters', look)


@pytest.mark.parametrize('puzzle', [True, False])
def test_the_puzzle_is_offered_for_the_ticked_ones_only_where_it_is_on(monkeypatch, puzzle):
    monkeypatch.setattr(catalog_browse, 'WEB_PUZZLE_ENABLED', puzzle)

    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        bar = _one(user, 'catalog-selection')
        offered = [e for e in bar.descendants() if e.props.get('icon') == 'extension' or e.props.get('name') == 'extension']
        assert len(offered) == (2 if puzzle else 0)       # the button, and a phone's menu

    _run_page('/catalog-browse?domain=Letters', look)


def test_a_badge_narrows_the_list_and_a_row_of_no_list_does_nothing():
    async def look(user, fake):
        assert await _until(lambda: _shown(user))
        box, sid = _one(user, 'catalog-list'), _shown(user)[0]
        _tell(user, box, 'click', {'id': 'not here', 'act': 'domain', 'value': 'Bible'})
        _tell(user, box, 'click', None)
        assert fake.asked[-1]['domain'] == 'Letters'
        _tell(user, box, 'click', {'id': sid, 'act': 'domain', 'value': 'Bible'})
        assert await _until(lambda: fake.asked[-1]['domain'] == 'Bible'), fake.asked

    _run_page('/catalog-browse?domain=Letters', look)


def test_the_window_goes_on_past_the_lists_page_and_the_chosen_go_alone():
    opened = []

    async def look(user, fake):
        assert await _until(lambda: _shown(user))
        ids, box = _shown(user), _one(user, 'catalog-list')
        _tell(user, box, 'click', {'id': ids[-1], 'act': 'open'})
        assert await _until(lambda: opened)
        results, index, host = opened[-1]
        assert index == len(ids) - 1 and [r['display']['id'] for r in results] == ids
        assert host.label(index) == f'{len(ids)} of {TOTAL} shelfmarks'
        assert host.more(1) and not host.more(-1)
        with user._client:
            host._draw_strip = lambda: None              # the strip is the window's, which is not drawn here
            after = await host.turn(1)
        assert [r['display']['id'] for r in after] == _shown(user) and len(after) == TOTAL - len(ids)
        assert host.label(0) == f'{len(ids) + 1} of {TOTAL} shelfmarks' and not host.more(1) and host.more(-1)
        assert fake.asked[-1]['offset'] == catalog_browse.PAGE_SIZE
        for sid in _shown(user):
            _tell(user, box, 'change', {'id': sid, 'on': True})
        user.find(marker='catalog-chosen-window').click()
        assert await _until(lambda: len(opened) == 2)
        results, index, host = opened[-1]
        assert index == 0 and len(results) == 2 and not host.more(1)
        assert host.label(1) == '2 of 2 selected'

    def window(search, _engine, index, _result, host=None):
        opened.append((search.displayed_results, index, host))
    with patch('web.pages.search_results.open_advanced_dialog', window):
        _run_page('/catalog-browse?domain=Letters', look)


# ── The rows ────────────────────────────────────────────────────────

ROW = {'sys_id': '99"1', 'shelfmark': '<b>T-S 1</b>', 'library': 'CUL', 'domains': [('A&B', 'A & "B"'), ('C', 'C'), ('D', 'D')],
       'identification': 'Known <i>', 'catalogued': True, 'date': '1100', 'about': 'What <script> it is', 'text': '<img src=x>',
       'printed': True, 'pgp': True, 'starred': False}


@pytest.mark.parametrize('drawn', [catalog_rows.card_html(ROW), catalog_rows.tile_html(ROW, True),
                                   catalog_window.strip_html([ROW], {'99"1'})])
def test_what_a_row_says_is_escaped(drawn):
    for raw in ('<b>T-S', 'Known <i>', '<script>', '<img src=x>', 'data-id="99"1"'):
        assert raw not in drawn, raw
    assert html.escape(ROW['shelfmark']) in drawn


def test_a_row_with_no_catalogue_record_says_so_unless_something_is_known_of_it(monkeypatch):
    monkeypatch.setattr(catalog_rows, 'tr', lambda s: s)
    bare = {**ROW, 'identification': '', 'about': '', 'catalogued': False}
    assert 'No catalogue record' in catalog_rows.card_html(bare)
    assert 'No catalogue record' not in catalog_rows.card_html({**bare, 'about': 'A letter'})


# ── What is done with the selected ones ─────────────────────────────

def test_what_the_reading_desk_and_the_puzzle_cannot_hold_is_left_out_and_said(monkeypatch):
    import asyncio
    rows = [{'sys_id': str(i), 'shelfmark': f'T-S {i}'} for i in range(5)]
    said, sent = [], {}
    room = SimpleNamespace(take=lambda ids: ids[:3], refusal=lambda fits, ids: (len(fits), len(ids)))
    monkeypatch.setattr(catalog_chosen, 'ui', SimpleNamespace(
        notify=lambda text, **_k: said.append(text), navigate=SimpleNamespace(to=lambda where: sent.setdefault('to', where))))
    monkeypatch.setattr(catalog_chosen, 'refusal_message', lambda over, _tr: f'{over}')
    monkeypatch.setattr(catalog_chosen, 'client_gone', lambda _page: False)
    monkeypatch.setattr(catalog_chosen, 'limit_for', lambda _what: room)
    monkeypatch.setattr('web.reading_desk_handoff.choice_limit', lambda: room)
    monkeypatch.setattr('web.reading_desk_handoff.open_in_reading_desk', lambda items: sent.setdefault('desk', items))
    monkeypatch.setattr('web.joins_lab_storage.stage_fragments_for_puzzle',
                        lambda ids, source: sent.setdefault('puzzle', ids) and True)
    asyncio.run(catalog_chosen.side_by_side(rows, None))
    catalog_chosen.to_puzzle(rows)
    assert [item['sys_id'] for item in sent['desk']] == sent['puzzle'] == ['0', '1', '2']
    assert sent['to'] == '/puzzle' and said == ['(3, 4)', '(3, 4)']


def test_several_go_to_a_new_list_and_a_second_press_adds_nothing_twice():
    made, added, done = [], [], []

    class Lists:
        data = {'lists': {}}

        async def create_list(self, name):
            made.append(name)
            return 'new-1'

    async def add(_mgr, ids, list_id):
        added.append((list(ids), list_id))
        return len(ids)

    async def driver(user: User) -> None:
        from web.components.add_to_list_dialog import show_add_many_to_list_dialog
        await user.open('/catalog-browse')
        with user._client:
            show_add_many_to_list_dialog(['1', '2'], Lists(), on_success=lambda: done.append(True))
        user.find(marker='add-many-add').click()                    # no name yet
        assert await _until(lambda: 'Please enter a list name' in str(user.notify.messages))
        user.find(marker='add-many-name').type('My finds')
        user.find(marker='add-many-add').click().click()
        assert await _until(lambda: done)
        assert (made, added, done) == (['My finds'], [(['1', '2'], 'new-1')], [True])

    with patch('web.components.add_to_list_dialog.require_login_for_lists', return_value=True), \
            patch('web.components.add_to_list_dialog.GlobalAuthState.is_logged_in', return_value=True), \
            patch('web.pages.search._bulk_add_items', add):
        _run_with(_patched(_Fjms()), driver)
