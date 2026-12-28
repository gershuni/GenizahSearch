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
from nicegui import events, ui
from nicegui.testing.user import User
from shared.best_text import V08, TextCredit
from tests.render_smoke.test_catalog_browse_criteria_render_smoke import _patched, _run_with, _until
from tests.render_smoke.test_catalog_browse_initial_load_render_smoke import _FakeFjms, _page_text
from web.components import results_trail
from web.pages import (catalog_browse, catalog_chosen, catalog_filters, catalog_rows, catalog_selection, catalog_start,
                       catalog_window)
from web.pages.catalog_selection import Chosen

TOTAL = catalog_browse.PAGE_SIZE + 2
ALL = [f'99000{i:04d}' for i in range(1, TOTAL + 1)]


class _Fjms(_FakeFjms):
    """TOTAL manuscripts, numbered; the list's page is the real slice of them."""

    def __init__(self):
        super().__init__()
        self.asked = []

    def get_browse_results(self, domain=None, author=None, work=None, offset=0, limit=50, **filters):
        if limit != 1:                    # (the start page's numbers ask for one row)
            self.asked.append({'domain': domain, 'offset': offset, **filters})
        return {'total': TOTAL, 'results': self.get_browse_records(ALL[offset:offset + limit])}

    def get_browse_records(self, sys_ids):
        return [{'sys_id': sid, 'title': f'Work of {sid}', 'domains': ['Letters', 'Bible'], 'catalogued': True,
                 'copy_span': '1100'} for sid in sys_ids]

    def get_browse_sys_ids(self, domain=None, **filters):
        self.asked.append({'domain': domain, 'whole': True, **filters})
        return list(ALL)

    def get_catalog_source_counts(self, sys_ids):
        return dict.fromkeys(sys_ids[:1], 2)

    def get_bibliography_counts(self, sys_ids):
        return dict(zip(sys_ids, (7, 1)))

    def get_catalog_detail(self, sys_id):
        return {'of': sys_id}

    def get_bibliography(self, sys_id):
        return [{'of': sys_id}]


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
    def forget():
        catalog_start._NUMBERS.clear()
        catalog_selection._kept.clear()
        results_trail.clear()
    forget()
    yield
    forget()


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


def test_the_tab_keeps_the_list_it_shows_until_the_reader_starts_over(monkeypatch):
    kept, sent, here = [], [], catalog_start.here_js
    monkeypatch.setattr(catalog_start, 'here_js', lambda query: kept.append(query) or here(query))

    async def look(user, _fake):
        with patch.object(user._client, 'run_javascript', lambda code, **_k: sent.append(code)):
            assert await _until(lambda: _shown(user) and kept)
            assert catalog_start.RESUME_HEAD not in user._client._head_html       # a list is what was asked for
            user.find(marker='catalog-start-over').click()
            assert await _until(lambda: user.went == ['/catalog-browse'])
            assert catalog_start.FORGET_JS in sent                                # before the page opens again
            sent.clear()

    for query in ('?domain=Letters', '?all=1'):
        _run_page('/catalog-browse' + query, look)
        assert set(kept) == {query}
        kept.clear()

    async def start(user, _fake):
        assert catalog_start.RESUME_HEAD in user._client._head_html
        assert not [e for e in user._client.elements.values() if 'catalog-start-over' in e._markers]
    _run_page('/catalog-browse', start)
    assert not kept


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


def test_the_box_over_the_list_selects_every_page_of_it_and_the_panel_says_from_where():
    async def look(user, fake):
        assert await _until(lambda: _shown(user))
        box, first = _one(user, 'catalog-list'), _shown(user)[0]
        user.find(marker='catalog-tick-all').trigger('change', {'on': True})
        assert await _until(lambda: f'{TOTAL} selected' in _page_text(user)), _page_text(user)
        assert [asked['domain'] for asked in fake.asked if asked.get('whole')] == ['Letters']
        assert len(re.findall(' checked', _one(user, 'catalog-items').content)) in (0, catalog_browse.PAGE_SIZE)
        _tell(user, box, 'change', {'id': first, 'on': False})
        assert f'{TOTAL - 1} selected' in _page_text(user)
        next(e for e in _one(user, 'catalog-chosen').descendants() if isinstance(e, ui.menu)).open()
        lists = _one(user, 'catalog-chosen-lists')
        assert await _until(lambda: 'data-act="drop-list"' in lists.content)
        assert _bare(lists.content).startswith(f'<section><div class="cat-of"><b>Domain: Letters</b><span>{TOTAL - 1}</span>')
        assert first not in re.findall(r'data-act="drop" data-value="(\d+)"', lists.content)
        _tell(user, lists, 'click', {'act': 'drop', 'value': ALL[1]})
        assert await _until(lambda: f'{TOTAL - 2} selected' in _page_text(user))
        _tell(user, lists, 'click', {'act': 'drop-list', 'value': '0'})
        assert await _until(lambda: not _one(user, 'catalog-selection').visible)

    _run_page('/catalog-browse?domain=Letters', look)


def test_one_goes_to_browse_and_several_to_the_reading_desk():
    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        box, (first, second) = _one(user, 'catalog-list'), _shown(user)[:2]

        def offered():
            return [name for name in ('browse', 'desk', 'window') if _one(user, f'catalog-chosen-{name}').visible]
        _tell(user, box, 'change', {'id': second, 'on': True})
        assert offered() == ['browse'] and not _one(user, 'catalog-marked').visible
        user.find(marker='catalog-chosen-browse').click()
        assert user.went == [f'/browse?sys_id={second}']
        _tell(user, box, 'change', {'id': first, 'on': True})
        assert offered() == ['desk', 'window']

    _run_page('/catalog-browse?domain=Letters', look)


def test_one_press_brings_up_the_bar_for_the_one_marked():
    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        box, bar, (first, second) = _one(user, 'catalog-list'), _one(user, 'catalog-selection'), _shown(user)[:2]
        marked, search = _one(user, 'catalog-marked'), _one(user, 'catalog-chosen-search')
        _tell(user, box, 'marked', {'id': second})
        assert bar.visible and marked.visible and marked.text == f'T-S {second[3:]}'
        assert not _one(user, 'catalog-chosen').visible and not _one(user, 'catalog-chosen-desk').visible
        assert search.text == 'Search in it'
        user.find(marker='catalog-chosen-browse').click()
        assert user.went[-1].startswith(f'/browse?sys_id={second}&')             # with the list and its place, as the row's own
        _tell(user, box, 'change', {'id': first, 'on': True})                   # a selection goes before it
        assert '1 selected' in _page_text(user) and not marked.visible
        user.find(marker='catalog-chosen-clear').click()
        assert await _until(lambda: marked.visible) and bar.visible
        user.find(marker='catalog-unmark').click()
        assert await _until(lambda: not bar.visible)
        _tell(user, box, 'marked', {'id': 'no such'})
        assert not bar.visible
        _tell(user, box, 'marked', {'id': first})
        user.find(marker='catalog-chosen-search').click()                       # the search takes a selection of one
        assert '1 selected' in _page_text(user) and 'chosen=' in user.went[-1]

    _run_page('/catalog-browse?domain=Letters', look)


@pytest.mark.parametrize('left', ({'total': 0, 'results': []}, {'total': 0, 'results': [], 'error': 'unread'}))
def test_a_list_left_with_nothing_takes_the_bar_of_the_one_marked_and_not_a_selection(left):
    fake = _Fjms()

    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        box, bar, (first, second) = _one(user, 'catalog-list'), _one(user, 'catalog-selection'), _shown(user)[:2]
        browse = _one(user, 'catalog-chosen-browse')

        def words(text):
            field = _one(user, 'catalog-words')
            field.set_value(text)
            _tell(user, field, 'keydown.enter', {})
        listing = fake.get_browse_results
        _tell(user, box, 'marked', {'id': second})
        assert bar.visible
        with patch.object(fake, 'get_browse_results', lambda *a, **k: dict(left)):
            words('nothing has this')
            assert await _until(lambda: not _shown(user))
            assert not bar.visible
            _tell(user, browse, 'click', {})                    # a press that was on its way
            assert user.went == []
        fake.get_browse_results = listing
        words('letters again')
        assert await _until(lambda: _shown(user))
        _tell(user, box, 'change', {'id': first, 'on': True})
        with patch.object(fake, 'get_browse_results', lambda *a, **k: dict(left)):
            words('nor this')
            assert await _until(lambda: not _shown(user))
            assert bar.visible and '1 selected' in _page_text(user)
            _tell(user, browse, 'click', {})
            assert user.went == [f'/browse?sys_id={first}']

    _run_page('/catalog-browse?domain=Letters', look, fake)


def test_the_panel_names_each_with_what_it_is_from_other_pages_too():
    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        user.find(marker='catalog-tick-all').trigger('change', {'on': True})
        assert await _until(lambda: f'{TOTAL} selected' in _page_text(user))
        next(e for e in _one(user, 'catalog-chosen').descendants() if isinstance(e, ui.menu)).open()
        lists = _one(user, 'catalog-chosen-lists')
        named = catalog_selection.NAMES_SHOWN
        assert named > catalog_browse.PAGE_SIZE                                  # some are of the next page
        assert await _until(lambda: lists.content.count('<span dir="auto">Work of ') == min(named, TOTAL)), lists.content[-300:]

    _run_page('/catalog-browse?domain=Letters', look)


def test_the_start_pages_pictures_are_the_sites_own():
    choices = catalog_start.catalog_start.SUBJECTS
    addresses = {catalog_start.picture_src(choice) for choice in choices}
    assert len(addresses) == len(choices)
    for address in addresses:
        assert re.fullmatch(r'/static/subjects/\d+\.jpg\?v=[0-9a-f]{10}', address)
    # taken by its own route, before the folder /static, which has no such files
    routes = [r.path for r in web_main.app.routes if getattr(r, 'path', '').startswith('/static')]
    assert routes.index('/static/subjects/{path:path}') < routes.index('/static/{path:path}')

    async def look(user, _fake):
        drawn = [e.props['src'] for s in user.find(marker='catalog-subject').elements for e in s.descendants() if e.tag == 'img']
        assert set(drawn) == addresses

    _run_page('/catalog-browse', look)


def test_a_manuscripts_browse_link_has_the_list_and_its_place():
    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        links = re.findall(r'href="(/browse[^"]*)"', _one(user, 'catalog-items').content)
        found = re.search(r'sys_id=(\d+)&amp;trail=([\w-]+)&amp;r=(\d+)', next(l for l in links if ALL[3] in l))
        assert found and found[3] == '3', links[:3]
        trail = results_trail._trails[found[2]]
        assert (trail.source, _bare(trail.name), trail.start, trail.total) == ('catalog', 'Domain: Letters', 0, TOTAL)
        assert len(trail.items) == TOTAL and trail.items[3].shelfmark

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
        assert _bare(host._title) == 'Domain: Letters, PGP: with a record'
        assert host.more(1) and not host.more(-1)
        with user._client:
            host._draw_strip = lambda: None              # the strip is the window's, which is not drawn here
            after = await host.turn(1)
        assert [r['display']['id'] for r in after] == _shown(user) and len(after) == TOTAL - len(ids)
        assert host.label(0) == f'{len(ids) + 1} of {TOTAL} shelfmarks' and not host.more(1) and host.more(-1)
        for sid in _shown(user):
            _tell(user, box, 'change', {'id': sid, 'on': True})
        user.find(marker='catalog-chosen-window').click()
        assert await _until(lambda: len(opened) == 2)
        results, index, host = opened[-1]
        assert index == 0 and len(results) == 2 and not host.more(1)
        assert host.label(1) == '2 of 2 selected' and host._title == 'The shelfmarks you selected'

    def window(search, _engine, index, _result, host=None):
        opened.append((search.displayed_results, index, host))
    with patch('web.pages.search_results.open_advanced_dialog', window):
        _run_page('/catalog-browse?domain=Letters&pgp=yes', look)


def test_what_a_manuscript_has_is_on_its_buttons_and_in_its_menu(monkeypatch):
    shown, sent = [], []
    monkeypatch.setattr('web.components.catalog_dialog.show_catalog_dialog',
                        lambda sid, _shelfmark, _fjms, catalog_detail: shown.append(('catalog', sid, catalog_detail['of'])))
    monkeypatch.setattr('web.components.bibliography_dialog.create_fjms_bibliography_dialog',
                        lambda entries, sid, _shelfmark: SimpleNamespace(open=lambda: shown.append(('bib', sid, entries[0]['of']))))
    monkeypatch.setattr(catalog_chosen, 'to_puzzle', lambda ids: sent.append(list(ids)))

    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        first, second, third = _shown(user)[:3]
        box, menu = _one(user, 'catalog-list'), _one(user, 'catalog-row-menu')
        drawn = _one(user, 'catalog-items').content.split('<article')
        assert [('data-act="catalog"' in one, 'data-act="bib"' in one) for one in drawn[1:4]] == [
            (True, True), (False, True), (False, False)]

        def entries():
            return [' '.join(e.text for e in item.descendants() if getattr(e, 'text', ''))
                    for item in menu.descendants() if type(item).__name__ == 'MenuItem']

        def press(words):
            item = next(i for i in menu.descendants() if type(i).__name__ == 'MenuItem'
                        and any(getattr(e, 'text', '') == words for e in i.descendants()))
            _tell(user, item, 'click', None)
        _tell(user, box, 'contextmenu', {'id': 'not here'})
        assert not menu.value
        _tell(user, box, 'contextmenu', {'id': third})
        assert menu.value and not any('Catalog' in e or 'Bibliography' in e for e in entries()), entries()
        _tell(user, box, 'contextmenu', {'id': first})
        assert 'Catalog Records (2)' in entries() and 'Bibliography FJMS (7)' in entries(), entries()
        press('Catalog Records (2)')
        assert await _until(lambda: shown == [('catalog', first, first)]), shown
        _tell(user, box, 'click', {'id': second, 'act': 'bib'})
        _tell(user, box, 'click', {'id': second, 'act': 'catalog'})         # it has none
        assert await _until(lambda: len(shown) == 2) and shown[1] == ('bib', second, second)
        press('Select this one')
        assert await _until(lambda: '1 selected' in _page_text(user))
        press('Add to Puzzle')
        assert await _until(lambda: sent == [[first]])

    _run_page('/catalog-browse?domain=Letters', look)


# ── The rows ────────────────────────────────────────────────────────

ROW = {'sys_id': '99"1', 'shelfmark': '<b>T-S 1</b>', 'library': 'CUL', 'domains': [('A&B', 'A & "B"'), ('C', 'C'), ('D', 'D')],
       'identification': 'Known <i>', 'catalogued': True, 'date': '1100', 'about': 'What <script> it is', 'text': '<img src=x>',
       'printed': True, 'pgp': True, 'starred': False, 'catalog': 1, 'bib': 0, 'url': '/browse?sys_id=99"1&source=<catalog>'}


@pytest.mark.parametrize('drawn', [catalog_rows.card_html(ROW), catalog_rows.tile_html(ROW, True),
                                   catalog_window.strip_html([ROW], {'99"1'})])
def test_what_a_row_says_is_escaped(drawn):
    for raw in ('<b>T-S', 'Known <i>', '<script>', '<img src=x>', 'data-id="99"1"', '<catalog>'):
        assert raw not in drawn, raw
    assert html.escape(ROW['shelfmark']) in drawn


def test_the_words_of_a_text_have_whose_they_are_at_the_lines_end(monkeypatch):
    monkeypatch.setattr(catalog_rows, 'tr', lambda s: s)
    drawn = catalog_rows.card_html({**ROW, 'credit': TextCredit('pgp', who='A. "B" <Editor>')})
    assert 'title="PGP edition (\u2068A. &quot;B&quot; &lt;Editor&gt;\u2069)">PGP</span></div>' in drawn
    automatic = catalog_rows.card_html({**ROW, 'credit': TextCredit(V08)})
    assert '>MiDRASH-v0.8</span></div>' in automatic
    assert 'cat-whose is-edition' in drawn and 'is-edition' not in automatic                     # a phone names editions alone
    assert 'cat-whose' not in catalog_rows.card_html(ROW)                                        # not known
    assert 'cat-text' not in catalog_rows.card_html({**ROW, 'text': '', 'credit': None})


def test_the_list_the_window_and_the_excel_file_have_the_best_text_and_the_titles_read_none(monkeypatch):
    """Each manuscript's text is asked for with ``BestTexts``; the panel of the selected ones shows no text."""
    asked, best = [], object()
    monkeypatch.setattr('web.components.shelfmark_tree_picker._best_texts', lambda: best)

    def details(ids, lang='en', *, best=None, chars=0, **_k):
        asked.append((best, chars))
        return {sid: {'snippet': f'words of {sid}', 'credit': TextCredit('fgp', who='An editor')} for sid in ids}
    monkeypatch.setattr(catalog_rows, 'row_details', details)

    async def look(user, _fake):
        assert await _until(lambda: _shown(user))
        drawn = ''.join(e.content for e in user._client.elements.values() if 'catalog-items' in e._markers)
        assert f'words of {ALL[0]}</span><span class="cat-whose is-edition"' in drawn and '>FGP</span>' in drawn
        assert asked == [(best, 0)]
        user.find(marker='catalog-tick-all').trigger('change', {'on': True})
        assert await _until(lambda: f'{TOTAL} selected' in _page_text(user))
        next(e for e in _one(user, 'catalog-chosen').descendants() if isinstance(e, ui.menu)).open()
        assert await _until(lambda: len(asked) == 2) and asked[1] == (None, 0)
        made = []
        monkeypatch.setattr(catalog_chosen, '_excel', lambda ids, _chosen, read, _bib: made.append(read(ids)) or _none())
        user.find(marker='catalog-chosen-excel').click()
        await user.should_see(marker='catalog-export-save')
        user.find(marker='catalog-export-save').click()
        assert await _until(lambda: made) and asked[2] == (best, catalog_browse.EXCEL_TEXT_CHARS)
        assert made[0][0]['credit'].name == 'FGP'

    async def _none():
        return None
    _run_page('/catalog-browse?domain=Letters', look)


def _bare(text):
    return re.sub('[\u2066-\u2069]', '', text)


def test_the_title_of_a_list_says_each_filter_by_its_name(monkeypatch):
    monkeypatch.setattr(catalog_filters, 'tr', lambda s: s)
    monkeypatch.setattr(catalog_filters, 'get_language', lambda: 'en')
    words = {'phrase': [], 'all': ['wedding', 'gift'], 'any': [], 'not': ['Fustat']}
    title = catalog_filters.list_title('Letters', '', 'Ketubba', words, ['CUL', 'JTS'], 'show_only', ['PGP: with a record'])
    assert _bare(title).startswith('Domain: Letters, Work / Title: Ketubba, Library: ')
    assert _bare(title).endswith('Text filter: wedding + gift, Without the words: Fustat, PGP: with a record')
    none = {key: [] for key in words}
    assert 'Without the library: ' in catalog_filters.list_title('', '', '', none, ['CUL'], 'exclude')
    assert catalog_filters.list_title('', '', '', none, ['CUL', 'JTS', 'BL', 'AIU'], 'show_only') == 'Library: only 4'
    assert catalog_filters.list_title('', '', '', none, [], 'show_only') == 'All the shelfmarks'


def test_a_manuscript_opens_on_the_image_its_picture_shows(monkeypatch):
    """The first, but for a microfilm: its middle one, past the START target, in the first volume."""
    known = {'many': (True, 41)}
    monkeypatch.setattr(catalog_window, '_opening', lambda sid: known.get(sid, (False, 0)))
    monkeypatch.setattr('genizah_core.get_volumes_for_sys_id', lambda sid: [
        {'ie_id': 'IE2', 'suffix': 2}, {'ie_id': 'IE1', 'suffix': 1}] if sid == 'many' else [])
    service = SimpleNamespace(page_count=lambda sid: {'few': 2, 'unknown': 9}.get(sid, 0))
    assert catalog_window.opens_on(service, 'many', 'CUL') == {'p_num': 1}
    assert catalog_window.opens_on(service, 'many', 'RNL') == {'p_num': 42, 'volume_ie': 'IE1'}
    assert catalog_window.opens_on(service, 'unknown', 'RNL') == {'p_num': 5, 'volume_ie': None}
    assert catalog_window.opens_on(service, 'few', 'RNL') == catalog_window.opens_on(service, 'none', 'RNL') == {'p_num': 1}


def test_a_row_with_no_catalogue_record_says_so_unless_something_is_known_of_it(monkeypatch):
    monkeypatch.setattr(catalog_rows, 'tr', lambda s: s)
    bare = {**ROW, 'identification': '', 'about': '', 'catalogued': False}
    assert 'No catalogue record' in catalog_rows.card_html(bare)
    assert 'No catalogue record' not in catalog_rows.card_html({**bare, 'about': 'A letter'})


# ── What is done with the selected ones ─────────────────────────────

def test_what_the_reading_desk_cannot_hold_is_left_out_and_said(monkeypatch):
    import asyncio
    chosen = Chosen()
    chosen.add([str(i) for i in range(9)], 'Domain: Letters')
    said, sent = [], {}
    room = SimpleNamespace(max_items=4, take=lambda ids: ids[:3], refusal=lambda fits, ids: (len(fits), len(ids)))
    monkeypatch.setattr(catalog_chosen, 'ui', SimpleNamespace(notify=lambda text, **_k: said.append(text)))
    monkeypatch.setattr(catalog_chosen, 'refusal_message', lambda over, _tr: f'{over}')
    monkeypatch.setattr(catalog_chosen, 'client_gone', lambda _page: False)
    monkeypatch.setattr('web.reading_desk_handoff.choice_limit', lambda: room)
    monkeypatch.setattr('web.reading_desk_handoff.open_in_reading_desk', lambda items: sent.setdefault('desk', items))
    asyncio.run(catalog_chosen.to_desk(chosen, lambda sid: f'T-S {sid}', None))
    assert sent['desk'] == [{'sys_id': str(i), 'shelfmark': f'T-S {i}'} for i in range(3)] and said == ['(3, 4)']


def test_the_puzzle_takes_so_many_at_once_and_none_of_more(monkeypatch):
    said, sent = [], []
    monkeypatch.setattr(catalog_chosen, 'ui', SimpleNamespace(
        notify=lambda text, **_k: said.append(text), navigate=SimpleNamespace(to=sent.append)))
    monkeypatch.setattr(catalog_chosen, 'tr', lambda s: s)
    monkeypatch.setattr('web.joins_lab_storage.stage_fragments_for_puzzle', lambda ids, source: sent.append(len(ids)) or True)
    most = catalog_chosen.PUZZLE_AT_ONCE
    catalog_chosen.to_puzzle(['x'] * (most + 1))
    assert not sent and said == [f'Up to {most} shelfmarks can go to the Puzzle at once. {most + 1} are selected.']
    catalog_chosen.to_puzzle(['x'] * most)
    assert sent == [most, '/puzzle'] and len(said) == 1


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
