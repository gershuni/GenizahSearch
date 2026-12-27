# -*- coding: utf-8 -*-
"""/lists: the page column, and edits that reach the right cloud row.

W1  The two helpers: a list item that is one page shows "<shelfmark> - Page N" (unless the
    web's own "Add page to list" already put that page in the shelfmark), and its Browse
    link opens that page -- only when the page is a number, because /browse takes
    ``page: int``. Rows from before the migration have no 'page' key: nothing changes.
W2  No web write sends ``page`` (inserts leave it NULL; note and tag edits are partial
    updates), so the website can never erase a page a desktop recorded. This is a guard:
    it held before this change too.
W3  An ordinary list's items are raw list_items rows (``id``, no ``item_id``). The page
    passed ``item.get('item_id')`` -- None -- to the note/tag edit and to Remove, whose
    ``int(item_id)`` raised, so every edit reported "could not be saved". Driven through
    the real page callbacks and the real UserListsManager down to a faked
    web.supabase_client: the edit and the removal address row 41. The recent list keeps
    its ``item_id``. With two cards, each button keeps its own row. A page row a desktop
    uploaded has a NULL shelfmark: its card and its edit dialog show the catalogue's
    shelfmark with the page.

The page is driven with a MagicMock ``ui`` (as tests/test_lists_page_write_callbacks.py
does): no NiceGUI client, no network, no Supabase.
"""
from __future__ import annotations

import asyncio
import inspect
import types
from unittest.mock import MagicMock

import pytest

import web.pages.lists as lists_page
import web.supabase_client as supabase_client
import web.translations as web_translations
import web.user_lists as user_lists
from web.auth_state import GlobalAuthState
from shared.genizah_translations import TRANSLATIONS


@pytest.fixture
def lang(monkeypatch):
    """Set the web interface language for one test (it is process-global)."""
    def _set(code):
        monkeypatch.setattr(web_translations, '_current_lang', code)
    _set('en')
    return _set


# ---------------------------------------------------------------------------
# W1 -- the helpers
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('page', [None, '', '   '])
def test_an_item_without_a_page_shows_its_shelfmark_unchanged(lang, page):
    assert lists_page.list_item_page_label('T-S 12.123', page) == 'T-S 12.123'
    assert lists_page.list_item_browse_url('990001', page) == '/browse?sys_id=990001'


def test_a_page_item_shows_page_n_and_browses_to_that_page(lang):
    assert lists_page.list_item_page_label('T-S 12.123', '3') == 'T-S 12.123 - Page 3'
    assert lists_page.list_item_page_label('T-S 12.123', 3) == 'T-S 12.123 - Page 3'
    assert lists_page.list_item_page_label('T-S 12.123', ' 12 ') == 'T-S 12.123 - Page 12'
    assert lists_page.list_item_browse_url('990001', '3') == '/browse?sys_id=990001&page=3'
    assert lists_page.list_item_browse_url('990001', 3) == '/browse?sys_id=990001&page=3'


def test_the_page_label_is_in_the_interface_language(lang):
    lang('he')
    assert lists_page.list_item_page_label('T-S 12.123', '3') == f"T-S 12.123 - {TRANSLATIONS['Page']} 3"


@pytest.mark.parametrize('shelfmark', [
    'T-S 12.123 - Page 3',        # web "Add page to list" in English
    'T-S 12.123 - עמוד 3',        # ... in Hebrew (today's translation of "Page")
    'T-S 12.123 - דף 3',          # ... in Hebrew (the older translation)
    'T-S 12.123 - Page 3  ',
])
def test_a_shelfmark_that_already_names_the_page_is_not_labelled_twice(lang, shelfmark):
    assert lists_page.list_item_page_label(shelfmark, '3') == shelfmark


@pytest.mark.parametrize('shelfmark', ['T-S 12.123 - Page 13', 'T-S 12.123 - Page 3a', 'T-S 3'])
def test_a_shelfmark_naming_another_page_still_gets_the_label(lang, shelfmark):
    assert lists_page.list_item_page_label(shelfmark, '3') == f'{shelfmark.rstrip()} - Page 3'


def test_an_unknown_page_is_labelled_but_browse_opens_the_first_page(lang):
    assert lists_page.list_item_page_label('T-S 12.123', 'Unknown') == 'T-S 12.123 - Page Unknown'
    assert lists_page.list_item_browse_url('990001', 'Unknown') == '/browse?sys_id=990001'
    assert lists_page.list_item_browse_url('990001', '٣') == '/browse?sys_id=990001'  # not an ASCII digit


def test_a_missing_shelfmark_with_a_page_shows_the_page_alone(lang):
    assert lists_page.list_item_page_label(None, '3') == 'Page 3'
    assert lists_page.list_item_page_label(None, None) is None


# ---------------------------------------------------------------------------
# W2 -- no web write carries page (guard)
# ---------------------------------------------------------------------------

class _RecordingClient:
    """A supabase client that records every list_items write and answers with one row."""

    def __init__(self):
        self.writes = []

    def table(self, name):
        client = self

        class _Query:
            def __init__(self):
                self.op = None
                self.payload = None
                self.filters = []

            def insert(self, payload):
                self.op, self.payload = 'insert', payload
                return self

            def update(self, payload):
                self.op, self.payload = 'update', payload
                return self

            def delete(self):
                self.op = 'delete'
                return self

            def eq(self, column, value):
                self.filters.append((column, value))
                return self

            def execute(self):
                client.writes.append((name, self.op, self.payload, list(self.filters)))
                row = dict(self.payload or {}, id=41)
                return types.SimpleNamespace(data=[row])

        return _Query()


@pytest.fixture
def signed_in(monkeypatch):
    monkeypatch.setattr(GlobalAuthState, 'is_logged_in', classmethod(lambda cls: True))
    monkeypatch.setattr(GlobalAuthState, 'get_user_id', classmethod(lambda cls: 'user-1'))


def test_no_web_list_item_write_sends_a_page(monkeypatch, signed_in):
    client = _RecordingClient()
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: client)
    # The manager builds the visitor's client on the loop through its own import
    # (its writes run in a worker, where storage is unreadable): patch that name too.
    monkeypatch.setattr(user_lists, 'get_user_client', lambda: client)
    mgr = user_lists.UserListsManager(None, None)

    assert supabase_client.add_list_item(7, '990001', shelfmark='T-S 1.1', fl_id='FL1', note='n')['success']
    # The manager's add_item accepts img= (the page) and must not pass it on.
    assert asyncio.run(mgr.add_item('990001', list_id='7', note='n', fl_id='FL1', img='3'))
    assert mgr.add_item_sync('990001', list_id='7', img='3')
    assert asyncio.run(mgr.update_item_note('41', 'a new note'))
    assert asyncio.run(mgr.update_item_tags('41', ['a', 'b']))

    kinds = [(op, table) for table, op, _payload, _filters in client.writes]
    assert kinds == [('insert', 'list_items')] * 3 + [('update', 'list_items')] * 2, kinds
    for _table, op, payload, _filters in client.writes:
        assert 'page' not in payload, (op, payload)
    updates = [(payload, filters) for _t, op, payload, filters in client.writes if op == 'update']
    assert updates == [({'note': 'a new note'}, [('id', 41)]), ({'tags': ['a', 'b']}, [('id', 41)])]


# ---------------------------------------------------------------------------
# W3 -- the card's edit and Remove reach the row id (driven through the page)
# ---------------------------------------------------------------------------

ORDINARY_LIST, RECENT_LIST = '7', '9'
ROW = {
    'id': 41, 'list_id': 7, 'sys_id': '990001', 'shelfmark': 'T-S 12.123', 'title': None,
    'fl_id': None, 'note': 'old note', 'tags': ['a'], 'page': '3',
}


class _FakeSupabase:
    """The web.supabase_client functions UserListsManager calls, as seen from web.user_lists."""

    def __init__(self):
        self.updates = []
        self.deletes = []

    def get_user_lists(self, user_id, *, client=None, **_kw):
        return [
            {'id': 7, 'name': 'Research', 'name_en': 'Research', 'is_default': False, 'is_system': False},
            {'id': 9, 'name': 'Recently Viewed', 'name_en': 'Recently Viewed', 'is_system': True},
        ]

    def get_projects(self, user_id, *, client=None, **_kw):
        return []

    def get_items_for_lists(self, list_ids, *, client):
        # The page reads items through web/lists_reads.py; delegate to the module's
        # get_list_items at call time, so a test that patches it still decides the rows.
        return {int(i): user_lists.get_list_items(int(i), client=client) for i in list_ids}

    def get_list_item_counts(self, *, client=None):
        return {}

    def get_list_items(self, list_id, *, client=None):
        return [dict(ROW)] if list_id == 7 else []

    def get_recent_items(self, user_id, *, client=None):
        return [{'sys_id': '990002', 'shelfmark': 'ENA 1.2', 'title': '', 'fl_id': ''}]

    def update_list_item(self, item_id, data, *, client=None):
        self.updates.append((item_id, data))
        return {'success': True, 'item': dict(ROW, **data)}

    def delete_list_item(self, item_id, *, client=None):
        self.deletes.append(item_id)
        return {'success': True}


@pytest.fixture
def page(monkeypatch, signed_in, lang):
    """create_lists_page() over a MagicMock ui, a real UserListsManager and a fake Supabase."""
    fake_ui = MagicMock(name='ui')
    monkeypatch.setattr(lists_page, 'ui', fake_ui)
    monkeypatch.setattr(lists_page, 'help_link', MagicMock(name='help_link'))   # it draws with its own ui
    import web.components.lists_write as runner_mod  # the write runner toasts through its own ui
    monkeypatch.setattr(runner_mod, 'ui', fake_ui)
    headings = []
    monkeypatch.setattr(lists_page, 'h1', MagicMock(name='h1'))
    monkeypatch.setattr(lists_page, 'h3', lambda text, **kw: headings.append(text) or MagicMock())
    selectors = []
    monkeypatch.setattr(lists_page, 'create_project_tree',
                        lambda **kw: selectors.append(kw['on_select']))
    # The page checks its client after each off-loop read; a MagicMock container has no
    # live client, so say the page is still there.
    monkeypatch.setattr(lists_page, 'client_gone', lambda element: False)
    # What a click on a tile (opens a list) or a row (opens its preview) runs.
    clicks = []
    monkeypatch.setattr(lists_page, '_clickable',
                        lambda element, handler, kind: clicks.append((kind, handler)) or element)

    cloud = _FakeSupabase()
    for name in ('get_user_lists', 'get_projects', 'get_list_items', 'get_recent_items',
                 'update_list_item', 'delete_list_item'):
        monkeypatch.setattr(user_lists, name, getattr(cloud, name))
    import web.lists_reads as lists_reads  # the page's reads, in one worker call
    for name in ('get_recent_items', 'get_items_for_lists', 'get_list_item_counts'):
        monkeypatch.setattr(lists_reads, name, getattr(cloud, name))
    monkeypatch.setattr(user_lists, 'get_user_client', lambda: object())
    mgr = user_lists.UserListsManager(None, None)
    monkeypatch.setattr(lists_page, 'state', types.SimpleNamespace(lists_mgr=mgr, meta_mgr=None))

    # The page builder draws spinners and schedules its first read; let it finish.
    _build_and_settle(lists_page.create_lists_page)
    assert selectors, 'the page did not build its list sidebar'
    # Choosing a list reads its items off the loop: run that read to the end.
    return types.SimpleNamespace(ui=fake_ui, cloud=cloud, headings=headings, clicks=clicks,
                                 select=lambda list_id: _run(selectors[-1](list_id)))


def _build_and_settle(build):
    async def _go():
        build()
        pending = asyncio.all_tasks() - {asyncio.current_task()}
        while pending:
            await asyncio.gather(*pending)
            pending = asyncio.all_tasks() - {asyncio.current_task()}
    asyncio.run(_go())


def _button_clicks(fake_ui, icon):
    """on_click of every icon-only button with this icon (a row's buttons have no text)."""
    return [c.kwargs['on_click'] for c in fake_ui.button.call_args_list
            if c.kwargs.get('icon') == icon and not c.args]


def _labelled_button_click(fake_ui, text):
    return next(c.kwargs['on_click'] for c in fake_ui.button.call_args_list
                if c.args and c.args[0] == text)


def _run(result):
    return asyncio.run(result) if inspect.isawaitable(result) else result


def _toasts(fake_ui):
    return [c.kwargs.get('type') for c in fake_ui.notify.call_args_list]


def test_an_ordinary_list_item_carries_its_row_id_and_shows_its_page(page):
    page.select(ORDINARY_LIST)

    (edit,) = _button_clicks(page.ui, lists_page.ICON_EDIT)
    (remove,) = _button_clicks(page.ui, lists_page.ICON_REMOVE)
    assert edit.__defaults__[0] == '41', 'the edit button does not carry the row id'
    assert remove.__defaults__[0] == '41', 'the remove button does not carry the row id'

    assert 'T-S 12.123 - Page 3' in page.headings
    (browse,) = _button_clicks(page.ui, lists_page.ICON_BROWSE)
    browse()
    page.ui.navigate.to.assert_called_with('/browse?sys_id=990001&page=3')


def test_the_note_and_tag_edit_reach_the_row(page):
    page.select(ORDINARY_LIST)
    (edit,) = _button_clicks(page.ui, lists_page.ICON_EDIT)
    edit()  # opens the edit dialog

    shown = [c.args[0] for c in page.ui.label.call_args_list if c.args]
    assert 'Item: T-S 12.123 - Page 3' in shown, shown

    # note_input = ui.textarea(...).classes(...).props(...); tags_input = ui.input(...) likewise
    page.ui.textarea.return_value.classes.return_value.props.return_value.value = 'new note'
    page.ui.input.return_value.classes.return_value.props.return_value.value = 'a, b'
    _run(_labelled_button_click(page.ui, 'Save')())

    assert page.cloud.updates == [(41, {'note': 'new note'}), (41, {'tags': ['a', 'b']})]
    assert 'negative' not in _toasts(page.ui), 'the edit reported "could not be saved"'
    assert 'positive' in _toasts(page.ui)


@pytest.mark.parametrize('edit_tags', [False, True], ids=['note-only', 'tags-edited'])
def test_a_note_only_save_leaves_a_tag_with_a_comma_alone(page, monkeypatch, edit_tags):
    # The field shows the tags joined with ', ' and a save splits it on ','. A desktop tag
    # may hold a comma, so the tags are sent only when the user changed the field.
    row = dict(ROW, tags=['Cairo, 12th c.'])
    monkeypatch.setattr(user_lists, 'get_list_items', lambda list_id, *, client=None: [dict(row)])
    page.select(ORDINARY_LIST)
    (edit,) = _button_clicks(page.ui, lists_page.ICON_EDIT)
    edit()
    shown = page.ui.input.call_args.kwargs['value']
    assert shown == 'Cairo, 12th c.'
    page.ui.textarea.return_value.classes.return_value.props.return_value.value = 'new note'
    tags_field = page.ui.input.return_value.classes.return_value.props.return_value
    tags_field.value = shown + ', more' if edit_tags else shown     # the field as the user left it
    _run(_labelled_button_click(page.ui, 'Save')())

    if edit_tags:
        assert page.cloud.updates == [(41, {'note': 'new note'}), (41, {'tags': ['Cairo', '12th c.', 'more']})]
    else:
        assert page.cloud.updates == [(41, {'note': 'new note'})]
    assert 'negative' not in _toasts(page.ui) and 'positive' in _toasts(page.ui)


def test_remove_reaches_the_row(page):
    page.select(ORDINARY_LIST)
    (remove,) = _button_clicks(page.ui, lists_page.ICON_REMOVE)
    _run(remove())

    assert page.cloud.deletes == [41]
    assert 'negative' not in _toasts(page.ui)


def test_the_recent_list_still_carries_its_item_id(page):
    page.select(RECENT_LIST)
    (edit,) = _button_clicks(page.ui, lists_page.ICON_EDIT)
    assert edit.__defaults__[0] == '990002'
    assert _button_clicks(page.ui, lists_page.ICON_REMOVE) == [], 'the recent list offers no Remove'
    (browse,) = _button_clicks(page.ui, lists_page.ICON_BROWSE)
    browse()
    page.ui.navigate.to.assert_called_with('/browse?sys_id=990002')


SECOND_ROW = {
    'id': 42, 'list_id': 7, 'sys_id': '990002', 'shelfmark': 'ENA 1.2', 'title': None,
    'fl_id': None, 'note': '', 'tags': [], 'page': None,
}


def _item_labels(fake_ui):
    """The edit dialog's "Item: ..." line, one per dialog opened so far."""
    return [c.args[0] for c in fake_ui.label.call_args_list
            if c.args and isinstance(c.args[0], str) and c.args[0].startswith('Item: ')]


def test_each_card_browses_to_and_edits_its_own_row(page, monkeypatch):
    # The card buttons are built in a loop: each must keep its own row's values, not the
    # last card's.
    monkeypatch.setattr(user_lists, 'get_list_items',
                        lambda list_id, *, client=None: [dict(ROW), dict(SECOND_ROW)])
    page.select(ORDINARY_LIST)

    assert 'T-S 12.123 - Page 3' in page.headings and 'ENA 1.2' in page.headings, page.headings

    browse_first, browse_second = _button_clicks(page.ui, lists_page.ICON_BROWSE)
    browse_first()
    page.ui.navigate.to.assert_called_with('/browse?sys_id=990001&page=3')
    browse_second()
    page.ui.navigate.to.assert_called_with('/browse?sys_id=990002')

    edits = _button_clicks(page.ui, lists_page.ICON_EDIT)
    removes = _button_clicks(page.ui, lists_page.ICON_REMOVE)
    assert [e.__defaults__[0] for e in edits] == ['41', '42']
    assert [r.__defaults__[0] for r in removes] == ['41', '42']

    edits[0]()
    edits[1]()
    assert _item_labels(page.ui) == ['Item: T-S 12.123 - Page 3', 'Item: ENA 1.2']

    _run(removes[1]())
    assert page.cloud.deletes == [42]


class _FakeMeta:
    """The catalogue lookups /lists makes for a card: shelfmark and title, and library."""

    def get_meta_for_id(self, sys_id):
        return ('T-S 12.123', '') if sys_id == '990001' else ('', '')

    def get_library_for_id(self, sys_id):
        return 'CUL' if sys_id == '990001' else None


def _cul(text):
    return f"{lists_page.get_library_display('CUL', short=False, lang='en')}, {text}"


@pytest.fixture
def desktop_page_row(page, monkeypatch):
    """A page entry a desktop uploaded: the page column is set and the shelfmark is NULL
    (the desktop sends only a shelfmark the user typed), so the card takes the shelfmark
    from the catalogue."""
    row = dict(ROW, shelfmark=None)
    monkeypatch.setattr(user_lists, 'get_list_items', lambda list_id, *, client=None: [dict(row)])
    monkeypatch.setattr(lists_page.state, 'meta_mgr', _FakeMeta())
    page.select(ORDINARY_LIST)
    return page


def test_a_desktop_page_row_shows_the_catalogue_shelfmark_and_its_page(desktop_page_row):
    headings = desktop_page_row.headings
    assert 'T-S 12.123 - Page 3' in headings, headings
    # the library on the line under it
    library = lists_page.get_library_display('CUL', short=False, lang='en')
    assert library in [c.args[0] for c in desktop_page_row.ui.label.call_args_list if c.args], library


def test_the_edit_dialog_names_a_desktop_page_row_as_its_card_does(desktop_page_row):
    (edit,) = _button_clicks(desktop_page_row.ui, lists_page.ICON_EDIT)
    edit()
    assert _item_labels(desktop_page_row.ui) == [f"Item: {_cul('T-S 12.123 - Page 3')}"]


def test_a_row_from_before_the_migration_shows_what_it_showed_before(page, monkeypatch):
    before = {k: v for k, v in ROW.items() if k != 'page'}
    monkeypatch.setattr(user_lists, 'get_list_items',
                        lambda list_id, *, client=None: [dict(before)])
    page.select(ORDINARY_LIST)

    assert 'T-S 12.123' in page.headings
    assert not any('Page' in h for h in page.headings if isinstance(h, str)), page.headings
    (browse,) = _button_clicks(page.ui, lists_page.ICON_BROWSE)
    browse()
    page.ui.navigate.to.assert_called_with('/browse?sys_id=990001')


# --------------------------------------------------------------------------- the text preview shows the item's page

def test_the_preview_page_is_the_items_page_when_that_is_a_number():
    assert lists_page.list_item_preview_page('3') == 3
    assert lists_page.list_item_preview_page(12) == 12
    for page in (None, '', 'Unknown', '0', '3a'):
        assert lists_page.list_item_preview_page(page) == 1, page


def _preview_pages(page, monkeypatch):
    """Choose the list's first row (its preview opens) and return the p_num of every page
    it read."""
    import web.services as services
    asked = []

    class _Service:
        is_ready = True

        def get_browse_page(self, sys_id, p_num=None, **kw):
            asked.append((sys_id, p_num))
            return types.SimpleNamespace(text='text')

    monkeypatch.setattr(services, 'get_service', lambda: _Service())
    rows = [handler for kind, handler in page.clicks if kind == 'item']
    assert rows, 'the list drew no row that opens a preview'
    asyncio.run(rows[0]())
    return asked


def test_the_text_preview_of_a_page_item_reads_that_page(page, monkeypatch):
    page.select(ORDINARY_LIST)
    assert _preview_pages(page, monkeypatch) == [('990001', 3)]


def test_the_text_preview_of_an_item_with_no_page_reads_the_first_page(page, monkeypatch):
    before = {k: v for k, v in ROW.items() if k != 'page'}
    monkeypatch.setattr(user_lists, 'get_list_items', lambda list_id, *, client=None: [dict(before)])
    page.select(ORDINARY_LIST)
    assert _preview_pages(page, monkeypatch) == [('990001', 1)]
